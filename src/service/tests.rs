//! The proxy service under saturation (Store no-hang §14.3, mqtt_mdns): the task that polls
//! rumqttc's event loop must never wait on rumqttc's request channel, which only polling drains.

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use mqtt_test_broker::{FakeBroker, QoS};
use rumqttc::v5::{AsyncClient, EventLoop, Request};
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::{Config, Service};
use crate::mdns::Mdns;
use crate::payload::ServiceEntry;
use crate::test_relay::Relay;
use crate::topics;

const PROXY: &str = "nohang-proxy";
const TY: &str = "_nohang-test._tcp";

static REALMS: AtomicU32 = AtomicU32::new(0);

/// The loopback interface, the only one the service's mDNS daemons keep once started (they bind
/// an OS-assigned port, so no mDNS reaches them either: `Mdns::isolated`).
fn loopback() -> String {
    if_addrs::get_if_addrs()
        .expect("the host's interfaces")
        .into_iter()
        .find(|i| i.is_loopback() && matches!(i.addr, if_addrs::IfAddr::V4(_)))
        .map(|i| i.name)
        .expect("a loopback interface")
}

/// A service on `broker`, in a realm of its own, with the request channel `main` gives it; and a
/// second handle on that channel, for a test that fills it.
fn service_on(broker: &FakeBroker) -> (Service, AsyncClient, EventLoop, String) {
    service_at(&broker.address())
}

/// [`service_on`], for a broker at `address` (a relay's, say).
fn service_at(address: &str) -> (Service, AsyncClient, EventLoop, String) {
    let realm = format!(
        "NoHang{}n{}",
        std::process::id(),
        REALMS.fetch_add(1, Ordering::SeqCst)
    );
    let options = crate::mqtt::proxy_options(address, &realm, PROXY);
    let (client, eventloop) = AsyncClient::new(options, crate::mqtt::REQUEST_CHANNEL);
    let mdns =
        Mdns::isolated(&loopback()).expect("mDNS daemons, isolated, on the loopback interface");
    let service = Service::new(
        Config {
            realm: realm.clone(),
            proxy: PROXY.into(),
        },
        mdns,
        client.clone(),
    );
    (service, client, eventloop, realm)
}

/// Queue QoS 1 publishes on `client`'s request channel until it is full.
fn fill_request_channel(client: &AsyncClient) {
    for _ in 0..10_000 {
        if client
            .try_publish("NoHang/fill", QoS::AtLeastOnce, false, "x")
            .is_err()
        {
            return;
        }
    }
    panic!("the request channel never filled");
}

/// Inherited entries, as the startup sweep records them, all due in the same tick `after` from
/// now: each is cleared with two publishes, so `entries` past half the request channel overfill
/// it in one tick.
fn inherit(service: &mut Service, entries: usize, after: Duration) {
    let due = Instant::now() + after;
    for i in 0..entries {
        service
            .inherited
            .insert((TY.to_string(), format!("inherited-{i}")), due);
    }
}

/// The startup sweep's expiry, against a broker withholding its acks: every inherited entry not
/// confirmed in time is cleared in one tick, two publishes each — 400 here, past the request
/// channel's 256 — while the broker goes on sending. The acks are then released, and every clear
/// and removal event must arrive. A service whose poller runs the tick (or a poller that waits for
/// the service to take what it forwards) is stuck, never reads those acks, and nothing more
/// arrives.
#[tokio::test(flavor = "multi_thread")]
async fn an_expiring_sweep_against_a_stalled_broker_completes_once_it_recovers() {
    const ENTRIES: usize = 200;
    let broker = FakeBroker::start_with_receive_max(2).await;
    let (mut service, _client, eventloop, realm) = service_on(&broker);
    inherit(&mut service, ENTRIES, Duration::from_secs(2));
    let service_prefix = format!("{realm}/Service/");
    let event_prefix = format!("{realm}/Event/");
    let arrived = |b: &FakeBroker| {
        let received = b.received();
        let clears = received
            .iter()
            .filter(|m| m.topic.starts_with(&service_prefix) && m.payload.is_empty())
            .count();
        let events = received
            .iter()
            .filter(|m| m.topic.starts_with(&event_prefix))
            .count();
        (clears, events)
    };

    let run = service.run(eventloop, std::future::pending());
    let driver = async {
        let subscribed = broker
            .wait_for_subscription(&topics::service_filter(&realm), Duration::from_secs(10))
            .await;
        assert!(subscribed, "the service never subscribed");
        broker.hold_acks();
        // Past the entries' due time: the tick's burst meets the held acks and fills the channel.
        tokio::time::sleep(Duration::from_secs(3)).await;
        // The broker goes on sending while the service is held (another proxy's liveness: the
        // service takes it and does nothing).
        for _ in 0..20 {
            assert!(
                broker.send(&topics::active_topic(&realm, "another-proxy"), "true"),
                "the service is not connected"
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        broker.release_acks();
        let done = broker
            .wait_until(Duration::from_secs(20), |b| {
                let (clears, events) = arrived(b);
                clears >= ENTRIES && events >= ENTRIES
            })
            .await;
        let (clears, events) = arrived(&broker);
        assert!(
            done,
            "{clears} of {ENTRIES} retained clears and {events} of {ENTRIES} removal events arrived after the broker \
             recovered — the poller waited on its own request channel, directly or through the service"
        );
    };
    tokio::select! {
        r = run => panic!("the service ended: {r:?}"),
        () = driver => {}
    }
}

/// Shutdown while the broker withholds its acks and the request channel is full: it must still
/// end, within its bound. A shutdown that queues its `Active=false` with nothing polling waits
/// for good. The flush cut short is an INFO (`bridge_shutdown_cut`), not a WARN: what holds it is
/// the broker, whose outage is logged already, and the last will says the same `Active=false`.
#[tokio::test(flavor = "multi_thread")]
async fn shutdown_against_a_stalled_broker_ends_within_its_bound() {
    // The service's run, and its shutdown, are polled on this thread.
    let (log, _capture) = crate::test_log::capture();
    let broker = FakeBroker::start_with_receive_max(2).await;
    let (service, client, eventloop, realm) = service_on(&broker);
    let (stop, stopped) = oneshot::channel::<()>();
    let run = service.run(eventloop, async {
        let _ = stopped.await;
    });
    tokio::pin!(run);
    let saturate = async {
        let subscribed = broker
            .wait_for_subscription(&topics::service_filter(&realm), Duration::from_secs(10))
            .await;
        assert!(subscribed, "the service never subscribed");
        broker.hold_acks();
        // Two publishes go in flight and are held; rumqttc then takes no more requests, and the
        // channel fills behind them.
        fill_request_channel(&client);
        let held = broker
            .wait_until(Duration::from_secs(5), |b| b.held_acks() == 2)
            .await;
        assert!(held, "the broker is not holding two acks");
        fill_request_channel(&client);
    };
    tokio::select! {
        r = &mut run => panic!("the service ended before its shutdown: {r:?}"),
        () = saturate => {}
    }

    let _ = stop.send(());
    let ended = tokio::time::timeout(Duration::from_secs(10), &mut run).await;
    assert!(
        ended.is_ok(),
        "the service had not stopped 10 s after its shutdown — the shutdown waited on a request channel nothing drains"
    );
    let cut = log.of_kind("bridge_shutdown_cut");
    let warns = log.at(tracing::Level::WARN);
    assert!(
        cut.len() == 1 && cut[0].level == tracing::Level::INFO && warns.is_empty(),
        "the flush cut short by the stalled broker logged {cut:?} and the WARNs {warns:?} — one INFO \
         `bridge_shutdown_cut` and no WARN were expected"
    );
}

/// Shutdown while the service is inside a handler held by a stalled broker (the sweep's burst,
/// waiting on a full request channel): the shutdown must not wait for the handler, which waits on
/// the broker.
#[tokio::test(flavor = "multi_thread")]
async fn shutdown_preempts_a_handler_held_by_a_stalled_broker() {
    let broker = FakeBroker::start_with_receive_max(2).await;
    let (mut service, _client, eventloop, realm) = service_on(&broker);
    inherit(&mut service, 200, Duration::from_secs(2));
    let (stop, stopped) = oneshot::channel::<()>();
    let run = service.run(eventloop, async {
        let _ = stopped.await;
    });
    tokio::pin!(run);
    let hold = async {
        let subscribed = broker
            .wait_for_subscription(&topics::service_filter(&realm), Duration::from_secs(10))
            .await;
        assert!(subscribed, "the service never subscribed");
        broker.hold_acks();
        // Past the entries' due time: the tick's handler is held on the full channel.
        tokio::time::sleep(Duration::from_secs(3)).await;
    };
    tokio::select! {
        r = &mut run => panic!("the service ended before its shutdown: {r:?}"),
        () = hold => {}
    }

    let _ = stop.send(());
    let ended = tokio::time::timeout(Duration::from_secs(10), &mut run).await;
    assert!(
        ended.is_ok(),
        "the service had not stopped 10 s after its shutdown — the shutdown waited for a handler held by the broker"
    );
}

/// A clean shutdown on a healthy broker publishes `Active=false`, retained (a clean disconnect
/// does not fire the last will), and ends as soon as the broker has taken its DISCONNECT.
#[tokio::test(flavor = "multi_thread")]
async fn shutdown_publishes_active_false() {
    let broker = FakeBroker::start().await;
    let (service, _client, eventloop, realm) = service_on(&broker);
    let (stop, stopped) = oneshot::channel::<()>();
    let run = service.run(eventloop, async {
        let _ = stopped.await;
    });
    tokio::pin!(run);
    let connected = async {
        let subscribed = broker
            .wait_for_subscription(&topics::service_filter(&realm), Duration::from_secs(10))
            .await;
        assert!(subscribed, "the service never subscribed");
    };
    tokio::select! {
        r = &mut run => panic!("the service ended before its shutdown: {r:?}"),
        () = connected => {}
    }

    let _ = stop.send(());
    let started = Instant::now();
    let ended = tokio::time::timeout(Duration::from_secs(10), &mut run).await;
    assert!(
        matches!(ended, Ok(Ok(()))),
        "the shutdown did not end cleanly: {ended:?}"
    );
    assert!(
        started.elapsed() < super::SHUTDOWN_FLUSH,
        "the shutdown took {:?} on a healthy broker — it never saw the broker take its DISCONNECT",
        started.elapsed()
    );
    let active = broker.received_on(&topics::active_topic(&realm, PROXY));
    let last = active
        .last()
        .map(|m| (String::from_utf8_lossy(&m.payload).into_owned(), m.retain));
    assert_eq!(
        last,
        Some(("false".to_string(), true)),
        "the last Active publish was not a retained \"false\""
    );
}

/// A catalog entry, as a resolved instance gives one.
fn entry(name: &str) -> ServiceEntry {
    ServiceEntry {
        name: name.to_string(),
        host: format!("{name}.local."),
        port: 7000,
        addrs: vec!["10.0.2.7".parse().expect("an address")],
        txt: Default::default(),
    }
}

/// The requests the service has queued on its (never polled) event loop, in order, each as
/// `subscribe <filter>` or `publish <topic>=<payload>` (with ` (retained)` when retained).
fn queued(eventloop: &mut EventLoop) -> Vec<String> {
    eventloop.clean();
    eventloop
        .pending
        .drain(..)
        .map(|request| match request {
            Request::Subscribe(s) => format!("subscribe {}", s.filters[0].path),
            Request::Unsubscribe(u) => format!("unsubscribe {}", u.filters[0]),
            Request::Publish(p) => format!(
                "publish {}={}{}",
                String::from_utf8_lossy(&p.topic),
                String::from_utf8_lossy(&p.payload),
                if p.retain { " (retained)" } else { "" }
            ),
            other => format!("{other:?}"),
        })
        .collect()
}

/// On every CONNACK (fleet class F4): the subscriptions first, then `Active=true` — a consumer
/// that sees the proxy live may rely on it hearing the realm — then the proxy's whole retained
/// catalog, from its own state: a broker restarted without persistence lost it, and a clean-start
/// reconnect dropped whatever was queued or in flight. The old order announced `Active` first,
/// and nothing republished the catalog, which the service publishes only when an entry changes.
#[tokio::test]
async fn every_connect_subscribes_then_announces_then_republishes_the_catalog() {
    let (log, _capture) = crate::test_log::capture();
    let (mut service, _client, mut eventloop, realm) = service_at("127.0.0.1:1");
    let key = (TY.to_string(), "Kitchen".to_string());
    service.catalog.insert(key.clone(), entry("Kitchen"));
    let catalog = format!(
        "publish {}={} (retained)",
        topics::service_topic(&realm, &key.0, &key.1, PROXY),
        serde_json::to_string(&entry("Kitchen")).expect("an entry serializes")
    );
    let active = format!("publish {}=true (retained)", topics::active_topic(&realm, PROXY));

    service.on_connected(Vec::new()).await;
    let first = queued(&mut eventloop);
    service.on_connected(Vec::new()).await;
    let again = queued(&mut eventloop);

    let expected_first = vec![
        format!("subscribe {}", topics::interest_filter(&realm)),
        format!("subscribe {}", topics::publish_filter(&realm)),
        format!("subscribe {}", topics::service_filter(&realm)),
        active.clone(),
        catalog.clone(),
    ];
    // Within the sweep window, which the first connect opened: `Service/#` again.
    let expected_again = vec![
        format!("subscribe {}", topics::interest_filter(&realm)),
        format!("subscribe {}", topics::publish_filter(&realm)),
        format!("subscribe {}", topics::service_filter(&realm)),
        active,
        catalog,
    ];
    assert!(
        first == expected_first && again == expected_again,
        "a connect queued, in order, {first:#?} and a reconnect {again:#?} — the subscriptions, then Active=true, \
         then the catalog were expected"
    );
    // The reconnect's INFO is the pump's `external_recovered`, once the outage proves over: one per
    // CONNACK here would be an INFO per cycle of a broker that keeps dropping the proxy.
    let connected: Vec<_> = log
        .of_kind("mqtt_connected")
        .iter()
        .map(|r| r.level)
        .collect();
    assert!(
        connected == [tracing::Level::INFO, tracing::Level::DEBUG],
        "a connect and a reconnect logged `mqtt_connected` at {connected:?} — INFO for the first, DEBUG after, \
         was expected"
    );
}

/// A broker restarted without persistence has lost every retained message: the proxy's catalog
/// must come back with its reconnect, though no entry has changed (Codex's re-review finding).
#[tokio::test(flavor = "multi_thread")]
async fn a_broker_that_lost_its_retained_catalog_gets_it_back_on_reconnect() {
    let first = FakeBroker::start().await;
    let relay = Relay::start(first.address()).await;
    let port = relay.port;
    let (mut service, _client, eventloop, realm) = service_at(&format!("127.0.0.1:{port}"));
    let key = (TY.to_string(), "Kitchen".to_string());
    service.catalog.insert(key.clone(), entry("Kitchen"));
    let topic = topics::service_topic(&realm, &key.0, &key.1, PROXY);

    let run = service.run(eventloop, std::future::pending());
    let driver = async {
        let subscribed = first
            .wait_for_subscription(&topics::service_filter(&realm), Duration::from_secs(10))
            .await;
        assert!(subscribed, "the service never subscribed");
        // The broker restarts, empty, where the proxy looks for it.
        let second = FakeBroker::start().await;
        drop(relay);
        let _relay = Relay::start_on(port, second.address()).await;
        let restored = second
            .wait_until(Duration::from_secs(10), |b| {
                b.received_on(&topic)
                    .iter()
                    .any(|m| m.retain && !m.payload.is_empty())
            })
            .await;
        assert!(
            restored,
            "the restarted broker never got the proxy's catalog entry back: {:?}",
            second.received()
        );
    };
    tokio::select! {
        r = run => panic!("the service ended: {r:?}"),
        () = driver => {}
    }
}

/// A topic whose publish a dropped connection lost gets the proxy's current value for it on the
/// reconnect: the entry, if the catalog holds one (the whole catalog goes again anyway), or its
/// clear, if the model says it is absent — a removal whose clear went down with the connection.
/// Nothing for another proxy's topic, for an inherited entry still awaiting its confirmation (the
/// sweep's to clear), or for a topic outside the catalog.
#[tokio::test]
async fn a_lost_publish_gets_the_models_value_again_on_the_reconnect() {
    let (mut service, _client, mut eventloop, realm) = service_at("127.0.0.1:1");
    let key = |instance: &str| (TY.to_string(), instance.to_string());
    let topic = |instance: &str, proxy: &str| topics::service_topic(&realm, TY, instance, proxy);
    service.catalog.insert(key("Kitchen"), entry("Kitchen"));
    service
        .inherited
        .insert(key("Attic"), Instant::now() + Duration::from_secs(60));
    service.on_connected(Vec::new()).await;
    let _ = queued(&mut eventloop);

    let dropped = vec![
        topic("Kitchen", PROXY),
        topic("Garage", PROXY),
        topic("Attic", PROXY),
        topic("Garage", "another-proxy"),
        topics::active_topic(&realm, PROXY),
        "Elsewhere/Garage".to_string(),
    ];
    service.on_connected(dropped).await;
    let again = queued(&mut eventloop);

    let expected = vec![
        format!("subscribe {}", topics::interest_filter(&realm)),
        format!("subscribe {}", topics::publish_filter(&realm)),
        format!("subscribe {}", topics::service_filter(&realm)),
        format!("publish {}=true (retained)", topics::active_topic(&realm, PROXY)),
        format!(
            "publish {}={} (retained)",
            topic("Kitchen", PROXY),
            serde_json::to_string(&entry("Kitchen")).expect("an entry serializes")
        ),
        format!("publish {}= (retained)", topic("Garage", PROXY)),
    ];
    assert!(
        again == expected,
        "the reconnect after a drop queued {again:#?} — the catalog's entry, and a clear for the lost topic the \
         catalog no longer holds, were expected"
    );
}

/// A removal whose clear the connection had not delivered when it dropped, end to end: rumqttc
/// drops the clear with the connection, the pump names the lost topic, and the service — whose
/// catalog no longer holds the entry — clears it again on the reconnect.
#[tokio::test(flavor = "multi_thread")]
async fn a_clear_lost_with_its_connection_is_sent_again_on_the_reconnect() {
    let broker = FakeBroker::start_with_receive_max(2).await;
    let relay = Relay::start(broker.address()).await;
    let (mut service, client, eventloop, realm) =
        service_at(&format!("127.0.0.1:{}", relay.port));
    // An inherited entry the sweep clears 4 s from now.
    let start = Instant::now();
    let key = (TY.to_string(), "Garage".to_string());
    service
        .inherited
        .insert(key.clone(), start + Duration::from_secs(4));
    let topic = topics::service_topic(&realm, &key.0, &key.1, PROXY);
    let active = topics::active_topic(&realm, PROXY);
    let cleared = |b: &FakeBroker| {
        b.received_on(&topic)
            .iter()
            .filter(|m| m.retain && m.payload.is_empty())
            .count()
    };

    let run = service.run(eventloop, std::future::pending());
    let driver = async {
        let announced = broker
            .wait_until(Duration::from_secs(10), |b| !b.received_on(&active).is_empty())
            .await;
        assert!(announced, "the service never announced itself");
        // Its ack is read; then two publishes fill the in-flight window, their acks held, and
        // the clear will wait behind them.
        tokio::time::sleep(Duration::from_millis(300)).await;
        broker.hold_acks();
        for i in 0..2 {
            client
                .try_publish(format!("NoHang/fill{i}"), QoS::AtLeastOnce, false, "x")
                .expect("queue a filler");
        }
        let held = broker
            .wait_until(Duration::from_secs(5), |b| b.held_acks() == 2)
            .await;
        assert!(held, "the broker is not holding two acks");
        // Past the entry's due time and the tick after it: the clear waits in the channel.
        tokio::time::sleep_until(start + Duration::from_millis(5500)).await;
        assert!(
            cleared(&broker) == 0,
            "the clear went out past the full window, so this test proves nothing"
        );

        relay.cut();
        let reconnected = broker
            .wait_until(Duration::from_secs(10), |b| b.connections() >= 2)
            .await;
        assert!(reconnected, "the service never reconnected");
        broker.release_acks();
        let again = broker
            .wait_until(Duration::from_secs(10), |b| cleared(b) >= 1)
            .await;
        assert!(
            again,
            "the clear queued when the connection dropped never reached the broker after the reconnect: {:?}",
            broker.received_on(&topic)
        );
    };
    tokio::select! {
        r = run => panic!("the service ended: {r:?}"),
        () = driver => {}
    }
}

/// The startup sweep listens on `Service/#` for its window (20 s), and a clean-start reconnect
/// drops every subscription: a reconnect inside the window must subscribe to it again, or the
/// sweep sees nothing more of what the broker retains under this proxy's id (re-review 3, D5).
/// Once the window has closed, a reconnect does not.
#[tokio::test]
async fn a_reconnect_within_the_sweep_window_subscribes_to_the_catalog_again() {
    let (mut service, _client, mut eventloop, realm) = service_at("127.0.0.1:1");
    let sweep = format!("subscribe {}", topics::service_filter(&realm));
    service.on_connected(Vec::new()).await;
    let first = queued(&mut eventloop);
    service.on_connected(Vec::new()).await;
    let within = queued(&mut eventloop);
    // The window closes (the sweep ended).
    service.sweep_until = None;
    service.on_connected(Vec::new()).await;
    let after = queued(&mut eventloop);
    assert!(
        first.contains(&sweep) && within.contains(&sweep) && !after.contains(&sweep),
        "the sweep's subscription was queued on the first connect: {}, on a reconnect within its window: {}, after \
         it: {} — first, within, and not after were expected",
        first.contains(&sweep),
        within.contains(&sweep),
        after.contains(&sweep)
    );
}

/// An inherited entry the broker hands over again — a reconnect within the sweep window
/// subscribes to `Service/#` afresh — keeps its first deadline: a broker that keeps dropping the
/// proxy would otherwise put the sweep off for as long as it flaps.
#[tokio::test]
async fn an_inherited_entry_handed_over_again_keeps_its_deadline() {
    let (mut service, _client, _eventloop, realm) = service_at("127.0.0.1:1");
    service.on_connected(Vec::new()).await;
    let topic = topics::service_topic(&realm, TY, "Attic", PROXY);
    let retained = || {
        let mut p = rumqttc::v5::mqttbytes::v5::Publish::new(&topic, QoS::AtLeastOnce, r#"{"name":"Attic"}"#, None);
        p.retain = true;
        p
    };
    service.on_mqtt_publish(retained()).await;
    let key = (TY.to_string(), "Attic".to_string());
    let deadline = service.inherited.get(&key).copied();
    tokio::time::sleep(Duration::from_millis(50)).await;
    service.on_mqtt_publish(retained()).await;
    let again = service.inherited.get(&key).copied();
    assert!(
        deadline.is_some() && again == deadline,
        "an inherited entry handed over again moved its deadline from {deadline:?} to {again:?}"
    );
}
