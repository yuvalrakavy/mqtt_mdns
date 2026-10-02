//! The proxy service: one actor owning all state, fed by the MQTT pump (which
//! polls the event loop in a task of its own), the mDNS browse channels, and a
//! periodic tick.

use mdns_sd::ServiceEvent;
use rumqttc::v5::mqttbytes::v5::Publish;
use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::{AsyncClient, EventLoop};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tracing::{debug, error, info, warn};

use crate::error::{Error, Result};
use crate::gates::{is_advertised, GateValues};
use crate::mdns::{instance_from_fullname, Mdns};
use crate::mqtt::{disconnect_flushed, publish_active, Incoming, OnError, Pump, PumpEvent};
use crate::payload::{PublishRequest, RemovalEvent, RemovalReason, ServiceEntry};
use crate::topics::{self, encode_instance, Parsed};

/// Wait after (re)connect before acting on publish requests, so retained gate
/// values (delivered on independent subscriptions, unordered) settle first —
/// otherwise a request whose retained gate is "false" would register and
/// immediately goodbye.
const SETTLE: Duration = Duration::from_millis(1500);
/// Grace before a removal clears the catalog (flap protection).
const REMOVAL_DEBOUNCE: Duration = Duration::from_secs(2);
/// How long an inherited (swept) retained entry may wait for live confirmation.
const SWEEP_GRACE: Duration = Duration::from_secs(15);
/// How long the startup sweep stays subscribed to `Service/#`.
const SWEEP_WINDOW: Duration = Duration::from_secs(20);
/// Re-registering a fullname immediately after its unregister makes the
/// registrar's RFC 6762 probing conflict with its own not-yet-propagated
/// goodbye and rename the service ("Name (2)"). Registrations within this
/// grace of an unregister are deferred to the tick.
const REREGISTER_GRACE: Duration = Duration::from_secs(2);
const TICK: Duration = Duration::from_millis(500);
/// Shutdown's flush as a whole: `Active=false`, the DISCONNECT, and the broker
/// taking both.
const SHUTDOWN_FLUSH: Duration = Duration::from_secs(2);

pub struct Config {
    pub realm: String,
    pub proxy: String,
}

type Key = (String, String); // (type, instance_key)

struct PublishEntry {
    request: PublishRequest,
    /// `Some(fullname)` while registered with mDNS.
    registered: Option<String>,
}

struct MdnsInput {
    ty: String,
    event: ServiceEvent,
}

pub struct Service {
    cfg: Config,
    mdns: Mdns,
    client: AsyncClient,

    interests: HashMap<String, HashSet<String>>,
    browse_forwarders: HashMap<String, tokio::task::JoinHandle<()>>,

    publishes: HashMap<Key, PublishEntry>,
    gate_values: GateValues,
    gate_refs: HashMap<String, usize>,

    /// Our retained `Service/` view (what we have published, by key).
    catalog: HashMap<Key, ServiceEntry>,
    /// Removals waiting out the debounce.
    pending_removals: HashMap<Key, Instant>,
    /// Swept-from-retained entries awaiting live confirmation.
    inherited: HashMap<Key, Instant>,
    /// Requests unregistered recently — re-registration waits out the grace.
    /// Keyed by request Key (NOT fullname: reconstructing the DNS-escaped
    /// fullname for dotted names is error-prone).
    unregister_grace: HashMap<Key, Instant>,

    settle_until: Instant,
    settled: bool,
    sweep_until: Option<Instant>,
    first_connect: bool,

    mdns_tx: mpsc::Sender<MdnsInput>,
    mdns_rx: mpsc::Receiver<MdnsInput>,
}

impl Service {
    pub fn new(cfg: Config, mdns: Mdns, client: AsyncClient) -> Self {
        let (mdns_tx, mdns_rx) = mpsc::channel(256);
        Service {
            cfg,
            mdns,
            client,
            interests: HashMap::new(),
            browse_forwarders: HashMap::new(),
            publishes: HashMap::new(),
            gate_values: HashMap::new(),
            gate_refs: HashMap::new(),
            catalog: HashMap::new(),
            pending_removals: HashMap::new(),
            inherited: HashMap::new(),
            unregister_grace: HashMap::new(),
            settle_until: Instant::now(),
            settled: false,
            sweep_until: None,
            first_connect: true,
            mdns_tx,
            mdns_rx,
        }
    }

    pub async fn run(
        mut self,
        eventloop: EventLoop,
        shutdown: impl std::future::Future<Output = ()>,
    ) -> Result<()> {
        // The event loop is polled by a task of its own that waits on nothing
        // else: the service's client calls wait on rumqttc's request channel,
        // which only polling drains (no-hang §14.3).
        let (pump, mut incoming) = Pump::start(eventloop, OnError::Retry);
        // Shutdown preempts whatever the service is doing, a publish waiting on a
        // stalled broker included, so that it is bounded as a whole.
        // WAIT: service-select
        let ended = tokio::select! {
            ended = self.work(&mut incoming) => ended,
            () = shutdown => Ok(()),
        };
        self.shutdown(&mut incoming).await;
        drop(pump);
        ended
    }

    /// What the pump forwards, the mDNS events and the tick, until the pump
    /// stops — which it does not while the service holds its client.
    async fn work(&mut self, incoming: &mut Incoming) -> Result<()> {
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            // WAIT: service-select
            tokio::select! {
                event = incoming.recv() => match event {
                    Some(PumpEvent::Connected { dropped }) => self.on_connected(dropped).await,
                    Some(PumpEvent::Publish(p)) => self.on_mqtt_publish(p).await,
                    // Only a DISCONNECT ends the proxy's pump, and only shutdown sends one.
                    Some(PumpEvent::Disconnected | PumpEvent::Ended(_)) | None => {
                        return Err(Error::Mqtt("the MQTT pump stopped".into()));
                    }
                },
                Some(input) = self.mdns_rx.recv() => self.on_mdns(input).await,
                _ = tick.tick() => self.on_tick().await,
            }
        }
    }

    /// Every CONNACK (fleet class F4): the subscriptions, then `Active=true`, then the proxy's
    /// whole retained model from its own state. `dropped` names the retained topics whose
    /// publishes a dropped connection lost (`PumpEvent::Connected`).
    async fn on_connected(&mut self, dropped: Vec<String>) {
        // A reconnect's own INFO is the pump's `external_recovered`, once the outage is over: one
        // here per CONNACK would be an INFO per cycle of a broker that keeps dropping the proxy.
        if self.first_connect {
            info!(kind = "mqtt_connected", proxy = %self.cfg.proxy, "connected to broker");
        } else {
            debug!(kind = "mqtt_connected", proxy = %self.cfg.proxy, "connected to broker again");
        }
        // A clean start keeps no subscription. They go first: a consumer that sees the proxy
        // live may rely on it hearing the realm.
        // WAIT: mqtt-request
        self.subscribe(&topics::interest_filter(&self.cfg.realm)).await;
        // WAIT: mqtt-request
        self.subscribe(&topics::publish_filter(&self.cfg.realm)).await;
        // Forget gate observations from the previous session: a retained gate
        // value CLEARED while we were away re-delivers nothing on re-subscribe,
        // and a stale falsified value would pin the gate OFF forever. Retained
        // values repopulate during the settle window; non-retained gates revert
        // to initial-ON (the documented agreement caveat).
        self.gate_values.clear();
        // The service is not the poller, so however many gates there are, a full
        // request channel is back-pressure here, drained by the pump.
        let gate_topics: Vec<String> = self.gate_refs.keys().cloned().collect();
        for topic in gate_topics {
            // WAIT: mqtt-request
            self.subscribe(&topic).await;
        }
        // The startup sweep listens on `Service/#` for its window. A clean-start reconnect dropped
        // that subscription with the rest, so a reconnect inside the window makes it again.
        if self.first_connect {
            self.first_connect = false;
            self.sweep_until = Some(Instant::now() + SWEEP_WINDOW);
        }
        if self.sweep_until.is_some() {
            // WAIT: mqtt-request
            self.subscribe(&topics::service_filter(&self.cfg.realm)).await;
        }
        publish_active(&self.client, &self.cfg.realm, &self.cfg.proxy, true).await;
        self.republish_catalog(dropped).await;
        self.settle_until = Instant::now() + SETTLE;
        self.settled = false;
    }

    /// The proxy's retained catalog, from its own state, sent again whole: a broker restarted
    /// without persistence lost it, and a dropped connection lost whatever it had in flight or
    /// queued — the service publishes an entry only when it changes, so nothing else would send
    /// it. Every entry goes out with its current value; and each lost topic of this proxy's that
    /// the model says is absent gets its clear again (a removal whose clear went down with the
    /// connection). An inherited entry, still awaiting its confirmation, is left to the sweep.
    async fn republish_catalog(&self, dropped: Vec<String>) {
        let mut publishes: Vec<(String, Vec<u8>)> = self
            .catalog
            .iter()
            .map(|((ty, instance_key), entry)| {
                let topic =
                    topics::service_topic(&self.cfg.realm, ty, instance_key, &self.cfg.proxy);
                let payload = serde_json::to_vec(entry).expect("ServiceEntry serializes");
                (topic, payload)
            })
            .collect();
        for topic in dropped {
            if let Some(Ok(Parsed::Service { ty, instance_key, proxy })) =
                topics::parse(&self.cfg.realm, &topic)
            {
                let key = (ty, instance_key);
                if proxy == self.cfg.proxy
                    && !self.catalog.contains_key(&key)
                    && !self.inherited.contains_key(&key)
                {
                    publishes.push((topic, Vec::new()));
                }
            }
        }
        if !publishes.is_empty() {
            debug!(entries = publishes.len(), "catalog sent again");
        }
        for (topic, payload) in publishes {
            if let Err(e) = crate::mqtt::publish_traced(&self.client, topic, true, payload).await {
                error!(kind = "catalog_publish_failed", error = %e, "publish failed");
            }
        }
    }

    async fn subscribe(&self, filter: &str) {
        // WAIT: mqtt-request
        if let Err(e) = self.client.subscribe(filter, QoS::AtLeastOnce).await {
            error!(kind = "mqtt_subscribe_failed", filter, error = %e, "subscribe failed");
        }
    }

    async fn on_mqtt_publish(&mut self, p: Publish) {
        let topic = String::from_utf8_lossy(&p.topic).into_owned();

        // Gate topics first — they may overlap contract topics, so this never
        // short-circuits contract handling.
        if self.gate_refs.contains_key(&topic) {
            let value = String::from_utf8_lossy(&p.payload).into_owned();
            let changed = self.gate_values.get(&topic) != Some(&value);
            if changed {
                debug!(kind = "gate_value", topic = %topic, value = %value, "gate observation");
                self.gate_values.insert(topic.clone(), value);
                self.evaluate_publishes_for_gate(&topic).await;
            }
        }

        match topics::parse(&self.cfg.realm, &topic) {
            None => {}
            Some(Err(reason)) => {
                warn!(kind = "contract_topic_invalid", topic = %topic, reason, "ignoring");
            }
            Some(Ok(Parsed::Interest { ty, consumer })) => {
                self.on_interest(ty, consumer, !p.payload.is_empty()).await;
            }
            Some(Ok(Parsed::Publish { ty, instance_key })) => {
                self.on_publish_request(ty, instance_key, &p.payload).await;
            }
            Some(Ok(Parsed::Service { ty, instance_key, proxy })) => {
                // Startup sweep: retained leftovers under our own id.
                if proxy == self.cfg.proxy
                    && p.retain
                    && self.sweep_until.is_some()
                    && !p.payload.is_empty()
                {
                    let key = (ty, instance_key);
                    if !self.catalog.contains_key(&key) && !self.inherited.contains_key(&key) {
                        debug!(kind = "sweep_inherited", ty = %key.0, instance = %key.1,
                               "inherited retained entry awaiting confirmation");
                        // Its first deadline stands: a reconnect within the window hands the
                        // entry over again, and a broker that keeps dropping the proxy must not
                        // put the sweep off.
                        self.inherited.insert(key, Instant::now() + SWEEP_GRACE);
                    }
                }
            }
            Some(Ok(Parsed::Active { .. })) => {}
        }
    }

    async fn on_interest(&mut self, ty: String, consumer: String, present: bool) {
        let consumers = self.interests.entry(ty.clone()).or_default();
        if present {
            if consumers.insert(consumer.clone()) {
                info!(kind = "interest_added", ty = %ty, consumer = %consumer, "interest added");
            }
            if !self.browse_forwarders.contains_key(&ty) {
                self.start_browse(&ty);
            }
        } else {
            if consumers.remove(&consumer) {
                info!(kind = "interest_removed", ty = %ty, consumer = %consumer, "interest removed");
            }
            if consumers.is_empty() {
                self.interests.remove(&ty);
                self.stop_browse_and_clear(&ty).await;
            }
        }
    }

    fn start_browse(&mut self, ty: &str) {
        match self.mdns.browse(ty) {
            Ok(receiver) => {
                info!(kind = "browse_started", ty, "browsing");
                let tx = self.mdns_tx.clone();
                let ty_owned = ty.to_string();
                let handle = tokio::spawn(async move {
                    // WAIT: mdns-browse
                    while let Ok(event) = receiver.recv_async().await {
                        // WAIT: mdns-forward
                        if tx.send(MdnsInput { ty: ty_owned.clone(), event }).await.is_err() {
                            break;
                        }
                    }
                });
                self.browse_forwarders.insert(ty.to_string(), handle);
            }
            Err(e) => error!(kind = "browse_failed", ty, error = %e, "cannot browse"),
        }
    }

    /// Interest gone: stop browsing and clear our catalog for the type — the
    /// catalog reflects ACTIVE browsing (a frozen catalog would never see
    /// removals).
    async fn stop_browse_and_clear(&mut self, ty: &str) {
        info!(kind = "browse_stopped", ty, "last interest withdrawn");
        self.mdns.stop_browse(ty);
        if let Some(handle) = self.browse_forwarders.remove(ty) {
            handle.abort();
        }
        let keys: Vec<Key> =
            self.catalog.keys().filter(|(t, _)| t == ty).cloned().collect();
        for key in keys {
            self.clear_catalog_entry(&key, RemovalReason::Withdrawn).await;
        }
        self.pending_removals.retain(|(t, _), _| t != ty);
        self.inherited.retain(|(t, _), _| t != ty);
    }

    async fn on_publish_request(&mut self, ty: String, instance_key: String, payload: &[u8]) {
        let key: Key = (ty, instance_key);

        if payload.is_empty() {
            if let Some(entry) = self.publishes.remove(&key) {
                info!(kind = "publish_request_removed", ty = %key.0, instance = %key.1, "request removed");
                if let Some(fullname) = entry.registered {
                    self.unregister_with_grace(&key, &fullname);
                }
                self.release_gates(&entry.request).await;
            }
            return;
        }

        let request: PublishRequest = match serde_json::from_slice(payload) {
            Ok(r) => r,
            Err(e) => {
                warn!(kind = "publish_request_invalid", ty = %key.0, instance = %key.1,
                      error = %e, "ignoring unparseable publish request");
                return;
            }
        };
        if let Err(reason) = request.validate() {
            warn!(kind = "publish_request_invalid", ty = %key.0, instance = %key.1,
                  reason, "ignoring invalid publish request");
            return;
        }

        match self.publishes.get(&key) {
            Some(existing) if existing.request == request => return, // no change
            Some(_) => info!(kind = "publish_request_updated", ty = %key.0, instance = %key.1, "request updated"),
            None => info!(kind = "publish_request_added", ty = %key.0, instance = %key.1, "request added"),
        }

        // Update: unregister the old registration first (goodbye + re-announce
        // is mDNS's native update), then swap gates and re-evaluate.
        if let Some(old) = self.publishes.remove(&key) {
            if let Some(fullname) = old.registered {
                self.unregister_with_grace(&key, &fullname);
            }
            self.acquire_gates(&request).await;
            self.release_gates(&old.request).await;
        } else {
            self.acquire_gates(&request).await;
        }

        self.publishes.insert(key.clone(), PublishEntry { request, registered: None });
        if self.settled {
            self.evaluate_publish(&key).await;
        }
    }

    async fn acquire_gates(&mut self, request: &PublishRequest) {
        for gate in &request.gates {
            let count = self.gate_refs.entry(gate.topic.clone()).or_insert(0);
            *count += 1;
            if *count == 1 {
                // WAIT: mqtt-request
                self.subscribe(&gate.topic).await;
            }
        }
    }

    async fn release_gates(&mut self, request: &PublishRequest) {
        for gate in &request.gates {
            if let Some(count) = self.gate_refs.get_mut(&gate.topic) {
                *count -= 1;
                if *count == 0 {
                    self.gate_refs.remove(&gate.topic);
                    self.gate_values.remove(&gate.topic);
                    // WAIT: mqtt-request
                    if let Err(e) = self.client.unsubscribe(&gate.topic).await {
                        warn!(kind = "mqtt_unsubscribe_failed", topic = %gate.topic, error = %e,
                              "unsubscribe failed");
                    }
                }
            }
        }
    }

    async fn evaluate_publishes_for_gate(&mut self, gate_topic: &str) {
        if !self.settled {
            return;
        }
        let keys: Vec<Key> = self
            .publishes
            .iter()
            .filter(|(_, e)| e.request.gates.iter().any(|g| g.topic == gate_topic))
            .map(|(k, _)| k.clone())
            .collect();
        for key in keys {
            self.evaluate_publish(&key).await;
        }
    }

    fn unregister_with_grace(&mut self, key: &Key, fullname: &str) {
        self.mdns.unregister(fullname);
        self.unregister_grace.insert(key.clone(), Instant::now() + REREGISTER_GRACE);
    }

    async fn evaluate_publish(&mut self, key: &Key) {
        let Some(entry) = self.publishes.get(key) else { return };
        let advertised = is_advertised(&entry.request.gates, &self.gate_values);
        match (&entry.registered, advertised) {
            (None, true) => {
                // Within the post-unregister grace, defer to the tick — see
                // REREGISTER_GRACE.
                if let Some(deadline) = self.unregister_grace.get(key) {
                    if Instant::now() < *deadline {
                        return;
                    }
                }
                let result = self.mdns.register(&key.0, &entry.request);
                match result {
                    Ok(fullname) => {
                        info!(kind = "service_registered", ty = %key.0, name = %entry.request.name,
                              fullname = %fullname, "registered on subnet");
                        if let Some(entry) = self.publishes.get_mut(key) {
                            entry.registered = Some(fullname);
                        }
                    }
                    Err(e) => {
                        error!(kind = "service_register_failed", ty = %key.0,
                               name = %entry.request.name, error = %e, "register failed");
                    }
                }
            }
            (Some(fullname), false) => {
                info!(kind = "service_withdrawn", ty = %key.0, name = %entry.request.name,
                      "all gates off — withdrawing");
                let fullname = fullname.clone();
                self.unregister_with_grace(key, &fullname);
                if let Some(entry) = self.publishes.get_mut(key) {
                    entry.registered = None;
                }
            }
            _ => {}
        }
    }

    async fn on_mdns(&mut self, input: MdnsInput) {
        match input.event {
            ServiceEvent::ServiceResolved(resolved) => {
                let Some(instance) = instance_from_fullname(resolved.get_fullname(), &input.ty)
                else {
                    return;
                };
                let key: Key = (input.ty.clone(), encode_instance(&instance));
                let mut addrs: Vec<std::net::IpAddr> =
                    resolved.get_addresses().iter().map(|a| a.to_ip_addr()).collect();
                addrs.sort();
                let txt: BTreeMap<String, String> = resolved
                    .get_properties()
                    .iter()
                    .map(|prop| (prop.key().to_string(), prop.val_str().to_string()))
                    .collect();
                let entry = ServiceEntry {
                    name: instance,
                    host: resolved.get_hostname().to_string(),
                    port: resolved.get_port(),
                    addrs,
                    txt,
                };
                self.pending_removals.remove(&key);
                self.inherited.remove(&key);
                if self.catalog.get(&key) != Some(&entry) {
                    info!(kind = "catalog_update", ty = %key.0, name = %entry.name, "instance resolved");
                    let topic = topics::service_topic(
                        &self.cfg.realm,
                        &key.0,
                        &key.1,
                        &self.cfg.proxy,
                    );
                    let payload = serde_json::to_vec(&entry).expect("ServiceEntry serializes");
                    if let Err(e) =
                        crate::mqtt::publish_traced(&self.client, topic, true, payload).await
                    {
                        error!(kind = "catalog_publish_failed", error = %e, "publish failed");
                    }
                    self.catalog.insert(key, entry);
                }
            }
            ServiceEvent::ServiceRemoved(_, fullname) => {
                let Some(instance) = instance_from_fullname(&fullname, &input.ty) else {
                    return;
                };
                let key: Key = (input.ty.clone(), encode_instance(&instance));
                if self.catalog.contains_key(&key) && !self.pending_removals.contains_key(&key) {
                    debug!(kind = "catalog_removal_pending", ty = %key.0, instance = %instance,
                           "removal debounce started");
                    self.pending_removals.insert(key, Instant::now() + REMOVAL_DEBOUNCE);
                }
            }
            other => debug!(kind = "mdns_event", ty = %input.ty, event = ?other, "event"),
        }
    }

    async fn on_tick(&mut self) {
        let now = Instant::now();

        if !self.settled && now >= self.settle_until {
            self.settled = true;
            let keys: Vec<Key> = self.publishes.keys().cloned().collect();
            for key in keys {
                self.evaluate_publish(&key).await;
            }
        }

        // Retry registrations deferred by the re-register grace.
        if self.settled && !self.unregister_grace.is_empty() {
            self.unregister_grace.retain(|_, deadline| now < *deadline);
            let deferred: Vec<Key> = self
                .publishes
                .iter()
                .filter(|(_, e)| e.registered.is_none())
                .map(|(k, _)| k.clone())
                .collect();
            for key in deferred {
                self.evaluate_publish(&key).await;
            }
        }

        let due: Vec<Key> = self
            .pending_removals
            .iter()
            .filter(|(_, deadline)| now >= **deadline)
            .map(|(k, _)| k.clone())
            .collect();
        for key in due {
            self.pending_removals.remove(&key);
            self.clear_catalog_entry(&key, RemovalReason::Removed).await;
        }

        let expired: Vec<Key> = self
            .inherited
            .iter()
            .filter(|(_, deadline)| now >= **deadline)
            .map(|(k, _)| k.clone())
            .collect();
        for key in expired {
            self.inherited.remove(&key);
            info!(kind = "sweep_expired", ty = %key.0, instance = %key.1,
                  "inherited retained entry not confirmed — clearing");
            self.clear_catalog_entry(&key, RemovalReason::Swept).await;
        }

        if let Some(deadline) = self.sweep_until {
            if now >= deadline && self.inherited.is_empty() {
                self.sweep_until = None;
                // WAIT: mqtt-request
                if let Err(e) =
                    self.client.unsubscribe(topics::service_filter(&self.cfg.realm)).await
                {
                    warn!(kind = "mqtt_unsubscribe_failed", error = %e, "unsubscribe failed");
                }
            }
        }
    }

    /// Clear a retained catalog entry (ours or inherited) and emit the event.
    async fn clear_catalog_entry(&mut self, key: &Key, reason: RemovalReason) {
        self.catalog.remove(key);
        let service_topic =
            topics::service_topic(&self.cfg.realm, &key.0, &key.1, &self.cfg.proxy);
        if let Err(e) =
            crate::mqtt::publish_traced(&self.client, service_topic, true, Vec::new()).await
        {
            error!(kind = "catalog_publish_failed", error = %e, "retained clear failed");
        }
        let event_topic = topics::event_topic(&self.cfg.realm, &key.0, &key.1, &self.cfg.proxy);
        let payload = serde_json::to_vec(&RemovalEvent { reason }).expect("event serializes");
        if let Err(e) = crate::mqtt::publish_traced(&self.client, event_topic, false, payload).await
        {
            warn!(kind = "event_publish_failed", error = %e, "removal event failed");
        }
        info!(kind = "catalog_removed", ty = %key.0, instance = %key.1, reason = ?reason, "cleared");
    }

    /// Graceful shutdown: goodbyes for our registrations, Active=false, but the
    /// catalog entries stay retained (a proxy bounce must not make every
    /// service "disappear" realm-wide) — Active gating covers the gap. Bounded
    /// as a whole, with the pump polling throughout.
    async fn shutdown(&mut self, incoming: &mut Incoming) {
        info!(kind = "proxy_shutdown", proxy = %self.cfg.proxy, "shutting down");
        for (_, entry) in self.publishes.iter() {
            if let Some(fullname) = &entry.registered {
                self.mdns.unregister(fullname);
            }
        }
        for (ty, handle) in self.browse_forwarders.drain() {
            self.mdns.stop_browse(&ty);
            handle.abort();
        }
        // A clean disconnect does NOT fire the last-will: publish it explicitly,
        // then disconnect, and wait until the broker closes the connection on the
        // DISCONNECT — it has then taken Active=false, queued before it. Past the
        // bound the process exits anyway; if the DISCONNECT never went out, the
        // connection drops without one, and the last will says the same.
        let (client, realm, proxy) = (&self.client, &self.cfg.realm, &self.cfg.proxy);
        // WAIT: shutdown-flush
        let flushed = tokio::time::timeout(SHUTDOWN_FLUSH, async {
            publish_active(client, realm, proxy, false).await;
            disconnect_flushed(client, incoming).await
        })
        .await;
        // Not a WARN: what holds the flush is the broker — down, or not answering — whose outage
        // is logged as one already, and the last will says the same `Active=false`. The fleet's
        // kind for a shutdown flush cut short (mqtt_ynca's too).
        if !matches!(flushed, Ok(true)) {
            info!(
                kind = "bridge_shutdown_cut",
                bound_ms = SHUTDOWN_FLUSH.as_millis() as u64,
                "Active=false not flushed within the shutdown bound; the last will says it instead"
            );
        }
        self.mdns.shutdown();
    }
}

#[cfg(test)]
mod tests;
