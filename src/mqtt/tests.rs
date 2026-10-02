//! The maintenance connections under saturation (Store no-hang §14.3, mqtt_mdns): `--cleanup`
//! must poll while it publishes its clears, and end within its bound. And the proxy's pump, which
//! keeps one event loop across reconnects.

use std::time::Duration;

use mqtt_test_broker::FakeBroker;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use super::*;

#[test]
fn broker_parsing() {
    assert_eq!(broker_host_port("localhost"), ("localhost".into(), 1883));
    assert_eq!(broker_host_port("10.0.1.5:2883"), ("10.0.1.5".into(), 2883));
    // Non-numeric suffix is part of the host (no port given).
    assert_eq!(broker_host_port("host:name"), ("host:name".into(), 1883));
}

/// The owner's overload ruling (no-hang §14.6): the forward queue drops nothing; past HIGH_WATER
/// unread publishes it raises its WARN once, and clears it back under LOW_WATER.
#[test]
fn a_backlog_past_high_water_is_flagged_once_and_cleared_when_it_drains() {
    let backlog = Backlog::default();
    for _ in 0..HIGH_WATER - 1 {
        backlog.pushed();
    }
    assert!(backlog.high_since.lock().unwrap().is_none(), "flagged below the high-water mark");
    backlog.pushed();
    let since = *backlog.high_since.lock().unwrap();
    assert!(since.is_some(), "not flagged at the high-water mark");
    backlog.pushed();
    assert_eq!(*backlog.high_since.lock().unwrap(), since, "flagged again while it stood");
    while backlog.depth.load(Ordering::SeqCst) > LOW_WATER + 1 {
        backlog.popped();
    }
    assert!(backlog.high_since.lock().unwrap().is_some(), "cleared above the low-water mark");
    backlog.popped();
    assert!(backlog.high_since.lock().unwrap().is_none(), "not cleared at the low-water mark");
}

/// A TCP relay between the client and the broker that a test can cut, as a network fault would:
/// the client sees its connection drop, and reconnects through the relay.
struct Relay {
    port: u16,
    links: Arc<Mutex<Vec<JoinHandle<()>>>>,
    task: JoinHandle<()>,
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
        self.cut();
    }
}

impl Relay {
    async fn start(upstream: String) -> Relay {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind the relay");
        let port = listener.local_addr().expect("the relay's address").port();
        let links = Arc::new(Mutex::new(Vec::new()));
        let held = links.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                let upstream = upstream.clone();
                let link = tokio::spawn(async move {
                    if let Ok(mut server) = TcpStream::connect(&upstream).await {
                        let _ = server.set_nodelay(true);
                        let _ = client.set_nodelay(true);
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                    }
                });
                held.lock().unwrap().push(link);
            }
        });
        Relay { port, links, task }
    }

    /// Drop every open connection through the relay.
    fn cut(&self) {
        for link in self.links.lock().unwrap().drain(..) {
            link.abort();
        }
    }
}

/// rumqttc 0.25 stops taking requests while a packet-id collision stands (a QoS 1 publish whose
/// id is still in flight), until that id's PUBACK arrives. A connection lost meanwhile is cleaned
/// up without the collision: the in-flight publishes are dropped by the reconnect (the broker
/// keeps no session), so that PUBACK never comes, and the proxy's event loop never takes another
/// request — no publish, no subscription, for good, while it goes on reconnecting. A subscription
/// made while publishes await their acks makes such a collision: it takes a packet id without
/// counting toward the in-flight limit, so the ids wrap onto a publish still in flight — the
/// service's subscriptions on every CONNACK, against a slow broker.
#[tokio::test(flavor = "multi_thread")]
async fn a_collision_standing_when_the_connection_drops_does_not_stop_the_event_loop_for_good() {
    let broker = FakeBroker::start_with_receive_max(2).await;
    let relay = Relay::start(broker.address()).await;
    let mut options = MqttOptions::new("collision", "127.0.0.1", relay.port);
    options.set_keep_alive(Duration::from_secs(5));
    let (client, events) = AsyncClient::new(options, 10);

    // Queued before the first poll, so the event loop takes them back to back once connected:
    // `a` takes packet id 1 (its ack held), the subscription 2, and `b` wraps to 1 — a collision,
    // standing while `a`'s ack is held.
    broker.hold_acks();
    client.try_publish("t/a", QoS::AtLeastOnce, false, "a").expect("queue a");
    client.try_subscribe("t/s", QoS::AtLeastOnce).expect("queue the subscription");
    client.try_publish("t/b", QoS::AtLeastOnce, false, "b").expect("queue b");
    let (_pump, _incoming) = Pump::start(events, OnError::Retry);
    assert!(broker.wait_for_subscription("t/s", Duration::from_secs(10)).await, "the client never subscribed");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        broker.received_on("t/b").is_empty(),
        "`b` was sent, so no collision stood and this test proves nothing"
    );

    relay.cut();
    assert!(
        broker.wait_until(Duration::from_secs(5), |b| b.connections() >= 2).await,
        "the pump never reconnected"
    );
    broker.release_acks();
    client.try_publish("t/c", QoS::AtLeastOnce, false, "c").expect("queue c");
    let sent = broker.wait_until(Duration::from_secs(10), |b| !b.received_on("t/c").is_empty()).await;
    assert!(
        sent,
        "nothing was sent after the reconnect: the collision standing at the drop outlived it, and the event loop \
         takes no request while one stands"
    );
}

/// The duplicate-id probe, on its pump: it reads a retained `Active` the broker hands it.
#[tokio::test(flavor = "multi_thread")]
async fn the_probe_reads_an_active_value() {
    let broker = FakeBroker::start().await;
    let address = broker.address();
    let probe = read_retained_active(&address, REALM, RETIRED);
    tokio::pin!(probe);
    let active = topics::active_topic(REALM, RETIRED);
    let driver = async {
        assert!(broker.wait_for_subscription(&active, Duration::from_secs(10)).await, "the probe never subscribed");
        assert!(broker.send(&active, "true"), "the probe is not connected");
    };
    tokio::select! {
        r = &mut probe => panic!("the probe ended before it was handed a value: {r:?}"),
        () = driver => {}
    }
    let read = tokio::time::timeout(Duration::from_secs(5), &mut probe).await;
    assert!(matches!(&read, Ok(Ok(Some(v))) if v == "true"), "the probe read {read:?}");
}

const REALM: &str = "NoHangCleanup";
const RETIRED: &str = "retired-proxy";
/// More retained entries than the cleanup's 64-slot request channel holds.
const ENTRIES: usize = 100;

fn retired_topics() -> Vec<String> {
    (0..ENTRIES).map(|i| topics::service_topic(REALM, "_nohang-test._tcp", &format!("entry-{i}"), RETIRED)).collect()
}

/// Once the cleanup has subscribed: hold the broker's acks, and hand it the retired id's entries
/// (the fake broker does not replay retained messages, so it sends them as a broker would).
async fn hand_over_entries(broker: &FakeBroker, entries: &[String]) {
    let subscribed = broker.wait_for_subscription(&topics::active_topic(REALM, RETIRED), Duration::from_secs(10)).await;
    assert!(subscribed, "the cleanup never subscribed");
    broker.hold_acks();
    for topic in entries {
        assert!(broker.send(topic, r#"{"name":"x"}"#), "the cleanup is not connected");
    }
}

fn clears_arrived(broker: &FakeBroker, entries: &[String]) -> usize {
    broker.received().iter().filter(|m| m.retain && m.payload.is_empty() && entries.contains(&m.topic)).count()
}

/// More clears than the request channel holds, while the broker withholds its acks; once they are
/// released, every clear must arrive and the cleanup finish. A cleanup that publishes with
/// nothing polling waits for good on the 65th.
#[tokio::test(flavor = "multi_thread")]
async fn a_cleanup_larger_than_its_channel_completes_once_the_broker_recovers() {
    let broker = FakeBroker::start_with_receive_max(2).await;
    let entries = retired_topics();
    let address = broker.address();
    let cleanup = cleanup(&address, REALM, RETIRED);
    tokio::pin!(cleanup);
    let driver = async {
        hand_over_entries(&broker, &entries).await;
        // The collection window (2 s) closes and the clears begin, against the held acks.
        tokio::time::sleep(Duration::from_secs(3)).await;
        broker.release_acks();
    };
    // A cleanup that ends before the broker recovers is judged by the same assertion below.
    let ended_early = tokio::select! {
        r = &mut cleanup => Some(r),
        () = driver => None,
    };
    let result = match ended_early {
        Some(r) => Ok(r),
        None => tokio::time::timeout(Duration::from_secs(20), &mut cleanup).await,
    };
    let cleared = clears_arrived(&broker, &entries);
    assert!(
        matches!(result, Ok(Ok(n)) if n == ENTRIES) && cleared == ENTRIES,
        "{cleared} of {ENTRIES} clears arrived, and the cleanup returned {result:?}, 20 s after the broker recovered — \
         nothing was polling its connection"
    );
}

/// The same cleanup against a broker that never recovers: it must fail within its bound.
#[tokio::test(flavor = "multi_thread")]
async fn a_cleanup_against_a_broker_that_never_recovers_fails_within_its_bound() {
    const BOUND: Duration = Duration::from_secs(5);
    let broker = FakeBroker::start_with_receive_max(2).await;
    let entries = retired_topics();
    let address = broker.address();
    let cleanup = cleanup_within(&address, REALM, RETIRED, BOUND);
    tokio::pin!(cleanup);
    tokio::select! {
        r = &mut cleanup => panic!("the cleanup ended before it was handed its entries: {r:?}"),
        () = hand_over_entries(&broker, &entries) => {}
    }

    let result = tokio::time::timeout(BOUND + Duration::from_secs(5), &mut cleanup).await;
    assert!(
        matches!(result, Ok(Err(_))),
        "the cleanup had not failed 5 s past its {} s bound against a stalled broker: {result:?}",
        BOUND.as_secs()
    );
}
