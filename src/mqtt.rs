//! MQTT plumbing: connection options, the pump that polls each connection's
//! event loop, the duplicate-id startup guard (probe connection), and the
//! `--cleanup` maintenance mode.

use rumqttc::v5::mqttbytes::v5::{LastWill, Packet, Publish};
use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::{AsyncClient, ConnectionError, Event, EventLoop, MqttOptions, Request};
use rumqttc::Outgoing;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{timeout, timeout_at, Instant};
use tracing::{info, warn};

use crate::error::{Error, Result};
use crate::topics;

pub const KEEP_ALIVE: Duration = Duration::from_secs(5);
/// The proxy connection's request channel. A full channel is back-pressure on
/// the service, never a cycle: the pump drains it, and waits on nothing else.
pub const REQUEST_CHANNEL: usize = 256;
/// After a connection error, the proxy's pump waits this long before polling
/// (and so reconnecting) again.
const RETRY: Duration = Duration::from_secs(1);
/// How long the duplicate-id probe listens for a retained `Active`.
const PROBE_WINDOW: Duration = Duration::from_millis(1500);
/// How long a probe waits for the broker to take its DISCONNECT.
const PROBE_DISCONNECT: Duration = Duration::from_millis(500);
/// How long `--cleanup` listens for the retired id's retained entries.
const CLEANUP_WINDOW: Duration = Duration::from_secs(2);
/// `--cleanup` as a whole: connect, collect, clear, and the broker taking every
/// clear.
const CLEANUP_BOUND: Duration = Duration::from_secs(30);

/// What the pump hands its connection's owner.
pub enum PumpEvent {
    /// The broker accepted a connection (the first, or a reconnection).
    Connected,
    Publish(Publish),
    /// The broker closed the connection on this client's DISCONNECT: it has
    /// taken every request queued before it. The pump has stopped.
    Disconnected,
    /// The connection failed, and the pump (started with [`OnError::End`]) has
    /// stopped.
    Ended(String),
}

/// What a pump does when its connection fails.
#[derive(Clone, Copy)]
pub enum OnError {
    /// WARN, wait [`RETRY`], and poll again, which reconnects: the proxy's own
    /// connection.
    Retry,
    /// Hand the owner [`PumpEvent::Ended`] and stop: the short-lived
    /// maintenance connections.
    End,
}

/// A forward queue past this many unread publishes is a WARN, once; back under
/// `LOW_WATER`, an INFO with how long it lasted. Nothing is dropped (Store
/// no-hang §14.6, ruling 1).
const HIGH_WATER: usize = 1000;
const LOW_WATER: usize = 100;

/// The forward queue's depth, and whether its high-water WARN is standing.
#[derive(Default)]
struct Backlog {
    depth: AtomicUsize,
    high_since: Mutex<Option<std::time::Instant>>,
}

impl Backlog {
    fn pushed(&self) {
        let depth = self.depth.fetch_add(1, Ordering::SeqCst) + 1;
        if depth >= HIGH_WATER {
            let mut high = self.high_since.lock().unwrap_or_else(|p| p.into_inner()); // WAIT: mqtt-backlog-lock
            if high.is_none() {
                *high = Some(std::time::Instant::now());
                warn!(kind = "mqtt_backlog_high", depth, "MQTT messages are arriving faster than the proxy handles them");
            }
        }
    }

    fn popped(&self) {
        let depth = self.depth.fetch_sub(1, Ordering::SeqCst) - 1;
        if depth <= LOW_WATER {
            let mut high = self.high_since.lock().unwrap_or_else(|p| p.into_inner()); // WAIT: mqtt-backlog-lock
            if let Some(since) = high.take() {
                info!(kind = "mqtt_backlog_drained", depth, lasted_ms = since.elapsed().as_millis() as u64,
                      "MQTT message backlog drained");
            }
        }
    }
}

/// Polls a connection's event loop in a task of its own (Store no-hang §14.3).
/// rumqttc's request channel drains only while the event loop is polled, so the
/// task that polls waits on nothing else — no publish, no subscribe, no bounded
/// send — and forwards what arrives on an unbounded queue. Dropping it stops the
/// task.
pub struct Pump {
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Pump {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The owner's end of the pump's queue.
pub struct Incoming {
    rx: tokio::sync::mpsc::UnboundedReceiver<PumpEvent>,
    backlog: Arc<Backlog>,
}

impl Incoming {
    pub async fn recv(&mut self) -> Option<PumpEvent> {
        let event = self.rx.recv().await; // WAIT: mqtt-pump-queue
        if matches!(event, Some(PumpEvent::Publish(_))) {
            self.backlog.popped();
        }
        event
    }
}

impl Pump {
    pub fn start(mut events: EventLoop, on_error: OnError) -> (Pump, Incoming) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let backlog = Arc::new(Backlog::default());
        let pushed = backlog.clone();
        let task = tokio::spawn(async move {
            // Set once rumqttc has written this client's DISCONNECT: the
            // connection's end is then the broker's answer, not a failure.
            let mut disconnecting = false;
            loop {
                let event = match events.poll().await { // WAIT: mqtt-poll
                    Ok(Event::Incoming(Packet::ConnAck(_))) => PumpEvent::Connected,
                    Ok(Event::Incoming(Packet::Publish(publish))) => {
                        pushed.pushed();
                        PumpEvent::Publish(publish)
                    }
                    Ok(Event::Outgoing(Outgoing::Disconnect)) => {
                        disconnecting = true;
                        continue;
                    }
                    Ok(_) => continue,
                    Err(_) if disconnecting => PumpEvent::Disconnected,
                    // Every client handle is gone: nothing more can be asked of it.
                    Err(ConnectionError::RequestsDone) => return,
                    Err(e) => match on_error {
                        OnError::End => PumpEvent::Ended(e.to_string()),
                        OnError::Retry => {
                            // rumqttc 0.25's clean-up after a failed poll moves the in-flight
                            // publishes to `pending` but leaves a packet-id collision standing,
                            // and while one stands the event loop takes no request — waiting for
                            // a PUBACK that cannot come once the connection is gone. Move it with
                            // the rest (`MqttState::clean`). (`End` never polls this loop again.)
                            if let Some(publish) = events.state.collision.take() {
                                events.pending.push_back(Request::Publish(publish));
                            }
                            warn!(kind = "mqtt_connection_error", error = %e, "event loop error; retrying");
                            tokio::time::sleep(RETRY).await;
                            continue;
                        }
                    },
                };
                let last = matches!(event, PumpEvent::Disconnected | PumpEvent::Ended(_));
                if tx.send(event).is_err() || last {
                    return;
                }
            }
        });
        (Pump { task }, Incoming { rx, backlog })
    }
}

/// Queue this client's DISCONNECT and wait until the broker closes the
/// connection on it — it has then taken every request queued before it.
/// `false` when the connection ended otherwise. Unbounded by itself (the network
/// may never answer), so every caller bounds it.
pub async fn disconnect_flushed(client: &AsyncClient, incoming: &mut Incoming) -> bool {
    // WAIT: mqtt-request
    if client.disconnect().await.is_err() {
        return false;
    }
    loop {
        match incoming.recv().await { // WAIT: mqtt-pump-queue
            Some(PumpEvent::Disconnected) => return true,
            Some(PumpEvent::Ended(_)) | None => return false,
            Some(PumpEvent::Connected | PumpEvent::Publish(_)) => {}
        }
    }
}

pub fn broker_host_port(broker: &str) -> (String, u16) {
    if let Some((host, port)) = broker.rsplit_once(':') {
        if let Ok(port) = port.parse::<u16>() {
            return (host.to_string(), port);
        }
    }
    (broker.to_string(), 1883)
}

/// Options for the real proxy connection: realm-qualified client id and the
/// retained `Active` last-will.
pub fn proxy_options(broker: &str, realm: &str, proxy: &str) -> MqttOptions {
    let (host, port) = broker_host_port(broker);
    let client_id = format!("{realm}-{proxy}");
    let mut options = MqttOptions::new(client_id, host, port);
    let last_will = LastWill::new(
        topics::active_topic(realm, proxy),
        "false".as_bytes(),
        QoS::AtLeastOnce,
        true,
        None,
    );
    options.set_keep_alive(KEEP_ALIVE).set_last_will(last_will);
    options
}

/// Options for short-lived maintenance connections (guard probe, cleanup):
/// throwaway unique client id, no last-will.
fn probe_options(broker: &str, realm: &str, proxy: &str, purpose: &str) -> MqttOptions {
    let (host, port) = broker_host_port(broker);
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    let client_id =
        format!("{realm}-{proxy}-{purpose}-{}-{nonce}", std::process::id());
    let mut options = MqttOptions::new(client_id, host, port);
    options.set_keep_alive(KEEP_ALIVE);
    options
}

/// Read the retained payload of `{realm}/Active/{proxy}` via a probe
/// connection. `None` = no retained value.
async fn read_retained_active(broker: &str, realm: &str, proxy: &str) -> Result<Option<String>> {
    let options = probe_options(broker, realm, proxy, "probe");
    let (client, eventloop) = AsyncClient::new(options, 16);
    // Polling first, in a task of its own: the probe's requests never wait on
    // the task that drains them (no-hang §14.3).
    let (_pump, mut incoming) = Pump::start(eventloop, OnError::End);
    let topic = topics::active_topic(realm, proxy);
    // WAIT: mqtt-request
    client
        .subscribe(&topic, QoS::AtLeastOnce)
        .await
        .map_err(|e| Error::Mqtt(format!("probe subscribe: {e}")))?;

    let deadline = Instant::now() + PROBE_WINDOW;
    let mut result = None;
    loop {
        match timeout_at(deadline, incoming.recv()).await { // WAIT: probe-window
            Ok(Some(PumpEvent::Publish(p))) => {
                if String::from_utf8_lossy(&p.topic) == topic {
                    result = Some(String::from_utf8_lossy(&p.payload).into_owned());
                    break;
                }
            }
            Ok(Some(PumpEvent::Ended(e))) => return Err(Error::Mqtt(format!("probe connection: {e}"))),
            Ok(Some(_)) => {}
            Ok(None) => return Err(Error::Mqtt("probe connection: the MQTT pump stopped".into())),
            Err(_) => break, // window elapsed with no retained value
        }
    }
    let _ = timeout(PROBE_DISCONNECT, disconnect_flushed(&client, &mut incoming)).await; // WAIT: probe-disconnect
    Ok(result)
}

/// The duplicate-id startup guard (spec: two-phase startup). Errors with
/// `ProxyIdClaimed` if a live owner holds the id after a keepalive grace.
pub async fn guard_duplicate_id(broker: &str, realm: &str, proxy: &str) -> Result<()> {
    if read_retained_active(broker, realm, proxy).await?.as_deref() != Some("true") {
        return Ok(());
    }
    warn!(
        kind = "proxy_id_claimed_recheck",
        proxy, "retained Active is \"true\" — waiting one keepalive interval to re-check"
    );
    tokio::time::sleep(KEEP_ALIVE + Duration::from_secs(2)).await;
    if read_retained_active(broker, realm, proxy).await?.as_deref() == Some("true") {
        return Err(Error::ProxyIdClaimed { proxy: proxy.to_string() });
    }
    Ok(())
}

/// `--cleanup <old-id>`: clear the retired proxy id's retained `Service/` and
/// `Active` entries. Returns the number of topics cleared.
pub async fn cleanup(broker: &str, realm: &str, old_id: &str) -> Result<usize> {
    cleanup_within(broker, realm, old_id, CLEANUP_BOUND).await
}

/// [`cleanup`], bounded as a whole by `bound`.
async fn cleanup_within(broker: &str, realm: &str, old_id: &str, bound: Duration) -> Result<usize> {
    let options = probe_options(broker, realm, old_id, "cleanup");
    let (client, eventloop) = AsyncClient::new(options, 64);
    // Polling first, in a task of its own, so the clears have an event loop
    // draining them however many there are: published with nothing polling, the
    // 65th clear waited on this 64-slot channel for good (no-hang §14.3).
    let (_pump, mut incoming) = Pump::start(eventloop, OnError::End);
    // WAIT: cleanup-bound
    match timeout(bound, clear_retired(&client, &mut incoming, realm, old_id)).await {
        Ok(cleared) => cleared,
        Err(_) => Err(Error::Mqtt(format!(
            "cleanup did not finish within {} s — is the broker stalled?",
            bound.as_secs()
        ))),
    }
}

/// Collect the retired id's retained entries, clear each, and wait until the
/// broker has taken every clear.
async fn clear_retired(client: &AsyncClient, incoming: &mut Incoming, realm: &str, old_id: &str) -> Result<usize> {
    // WAIT: mqtt-request
    client
        .subscribe(topics::service_filter(realm), QoS::AtLeastOnce)
        .await
        .map_err(|e| Error::Mqtt(format!("cleanup subscribe: {e}")))?;
    // WAIT: mqtt-request
    client
        .subscribe(topics::active_topic(realm, old_id), QoS::AtLeastOnce)
        .await
        .map_err(|e| Error::Mqtt(format!("cleanup subscribe: {e}")))?;

    // Collect retained topics belonging to the retired id.
    let mut to_clear: Vec<String> = Vec::new();
    let deadline = Instant::now() + CLEANUP_WINDOW;
    loop {
        match timeout_at(deadline, incoming.recv()).await { // WAIT: cleanup-window
            Ok(Some(PumpEvent::Publish(p))) => {
                if p.payload.is_empty() {
                    continue;
                }
                let topic = String::from_utf8_lossy(&p.topic).into_owned();
                let owned = match topics::parse(realm, &topic) {
                    Some(Ok(topics::Parsed::Service { proxy, .. })) => proxy == old_id,
                    Some(Ok(topics::Parsed::Active { proxy })) => proxy == old_id,
                    _ => false,
                };
                if owned && !to_clear.contains(&topic) {
                    to_clear.push(topic);
                }
            }
            Ok(Some(PumpEvent::Ended(e))) => return Err(Error::Mqtt(format!("cleanup connection: {e}"))),
            Ok(Some(_)) => {}
            Ok(None) => return Err(Error::Mqtt("cleanup connection: the MQTT pump stopped".into())),
            Err(_) => break,
        }
    }

    // A full channel is back-pressure here: the pump drains it as the broker acks.
    for topic in &to_clear {
        info!(kind = "cleanup_clear", topic, "clearing retained entry");
        // WAIT: mqtt-request
        client
            .publish(topic.clone(), QoS::AtLeastOnce, true, Vec::<u8>::new())
            .await
            .map_err(|e| Error::Mqtt(format!("cleanup publish: {e}")))?;
    }

    // The broker closes the connection on the DISCONNECT only after taking every
    // clear queued before it.
    if !disconnect_flushed(client, incoming).await {
        return Err(Error::Mqtt("cleanup connection ended before the broker took every clear".into()));
    }
    Ok(to_clear.len())
}

/// Publish with the fleet traceparent user-property when a trace is current.
pub async fn publish_traced(
    client: &AsyncClient,
    topic: String,
    retain: bool,
    payload: Vec<u8>,
) -> std::result::Result<(), rumqttc::v5::ClientError> {
    let mut props = rumqttc::v5::mqttbytes::v5::PublishProperties::default();
    if let Some(tp) = tracing_init::traceparent::current() {
        props.user_properties.push(("traceparent".into(), tp));
    }
    // WAIT: mqtt-request
    client
        .publish_with_properties(topic, QoS::AtLeastOnce, retain, payload, props)
        .await
}

/// Re-publishes that every (re)connect needs: announce liveness.
pub async fn publish_active(client: &AsyncClient, realm: &str, proxy: &str, up: bool) {
    let payload = if up { "true" } else { "false" };
    if let Err(e) = publish_traced(
        client,
        topics::active_topic(realm, proxy),
        true,
        payload.as_bytes().to_vec(),
    )
    .await
    {
        warn!(kind = "active_publish_failed", error = %e, "failed to publish Active");
    }
}

#[cfg(test)]
mod tests;
