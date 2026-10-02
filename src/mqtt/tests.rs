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
    assert!(
        backlog.high_since.lock().unwrap().is_none(),
        "flagged below the high-water mark"
    );
    backlog.pushed();
    let since = *backlog.high_since.lock().unwrap();
    assert!(since.is_some(), "not flagged at the high-water mark");
    backlog.pushed();
    assert_eq!(
        *backlog.high_since.lock().unwrap(),
        since,
        "flagged again while it stood"
    );
    while backlog.depth.load(Ordering::SeqCst) > LOW_WATER + 1 {
        backlog.popped();
    }
    assert!(
        backlog.high_since.lock().unwrap().is_some(),
        "cleared above the low-water mark"
    );
    backlog.popped();
    assert!(
        backlog.high_since.lock().unwrap().is_none(),
        "not cleared at the low-water mark"
    );
}

fn a_publish() -> PumpEvent {
    PumpEvent::Publish(Publish::new("NoHang/t", QoS::AtLeastOnce, "x", None))
}

/// The backlog's flag lock is held to read or set one timestamp, and nothing else waits under
/// it (`mqtt-backlog-lock`): its WARN and INFO are logged once the lock is released, since a log
/// destination may block (tracing-init's file and console writers are synchronous).
#[tokio::test]
async fn the_backlog_logs_nothing_while_it_holds_its_lock() {
    let backlog = Arc::new(Backlog::default());
    let under_lock = Arc::new(AtomicUsize::new(0));
    let probe = {
        let (backlog, under_lock) = (backlog.clone(), under_lock.clone());
        move |_: &crate::test_log::Record| {
            if backlog.high_since.try_lock().is_err() {
                under_lock.fetch_add(1, Ordering::SeqCst);
            }
        }
    };
    let (log, _capture) = crate::test_log::capture_with(probe);
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut incoming = Incoming {
        rx,
        backlog: backlog.clone(),
    };

    // An episode raised and drained (a WARN, then an INFO), then raised again and left standing
    // when the connection ends.
    for _ in 0..HIGH_WATER {
        backlog.pushed();
        tx.send(a_publish()).expect("queue a publish");
    }
    let drained = timeout(Duration::from_secs(5), async {
        while backlog.depth.load(Ordering::SeqCst) > LOW_WATER {
            incoming.recv().await;
        }
    })
    .await;
    assert!(
        drained.is_ok(),
        "reading the queue never brought its depth under the low-water mark"
    );
    for _ in 0..HIGH_WATER {
        backlog.pushed();
        tx.send(a_publish()).expect("queue a publish");
    }
    drop(incoming);

    let records = log.records();
    assert!(
        records.len() >= 3,
        "the backlog logged too little to judge: {records:?}"
    );
    let held = under_lock.load(Ordering::SeqCst);
    assert_eq!(
        held,
        0,
        "{held} of the backlog's {} records were logged while it held its lock: {records:?}",
        records.len()
    );
}

/// The connection's end with publishes still unread (no-hang §14.6): they are counted, and a
/// standing high-water episode is closed, not left open for good.
#[tokio::test]
async fn unread_publishes_at_the_connections_end_are_counted_and_close_the_episode() {
    let (log, _capture) = crate::test_log::capture();
    let backlog = Arc::new(Backlog::default());
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut incoming = Incoming {
        rx,
        backlog: backlog.clone(),
    };
    for _ in 0..HIGH_WATER + 5 {
        backlog.pushed();
        tx.send(a_publish()).expect("queue a publish");
    }
    for _ in 0..5 {
        incoming.recv().await;
    }
    drop(incoming);

    let closed = log.of_kind("mqtt_backlog_drained");
    let discarded = HIGH_WATER.to_string();
    assert!(
        closed.len() == 1 && closed[0].field("discarded") == Some(discarded.as_str()),
        "the connection ended with {HIGH_WATER} publishes unread and its high-water episode standing, and the \
         episode was not closed with their count: {:?}",
        log.records()
    );
    assert!(
        backlog.high_since.lock().unwrap().is_none(),
        "the high-water episode outlived its connection"
    );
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
        Relay::start_on(0, upstream).await
    }

    /// A relay on `port` (0: an ephemeral one) — the port of a relay dropped before, to bring a
    /// broker back where its clients look for it.
    async fn start_on(port: u16, upstream: String) -> Relay {
        let listener = TcpListener::bind(("127.0.0.1", port))
            .await
            .expect("bind the relay");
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
    client
        .try_publish("t/a", QoS::AtLeastOnce, false, "a")
        .expect("queue a");
    client
        .try_subscribe("t/s", QoS::AtLeastOnce)
        .expect("queue the subscription");
    client
        .try_publish("t/b", QoS::AtLeastOnce, false, "b")
        .expect("queue b");
    let (_pump, _incoming) = Pump::start(events, OnError::Retry);
    assert!(
        broker
            .wait_for_subscription("t/s", Duration::from_secs(10))
            .await,
        "the client never subscribed"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        broker.received_on("t/b").is_empty(),
        "`b` was sent, so no collision stood and this test proves nothing"
    );

    relay.cut();
    assert!(
        broker
            .wait_until(Duration::from_secs(5), |b| b.connections() >= 2)
            .await,
        "the pump never reconnected"
    );
    broker.release_acks();
    client
        .try_publish("t/c", QoS::AtLeastOnce, false, "c")
        .expect("queue c");
    let sent = broker
        .wait_until(Duration::from_secs(10), |b| {
            !b.received_on("t/c").is_empty()
        })
        .await;
    assert!(
        sent,
        "nothing was sent after the reconnect: the collision standing at the drop outlived it, and the event loop \
         takes no request while one stands"
    );
}

/// rumqttc 0.25's clean-up after a failed poll moves every in-flight publish, and every request
/// still queued in its channel, to its `pending` queue — and its next connection clears `pending`,
/// since a clean start has no session to resume. So whatever the proxy had asked for when its
/// connection dropped was dropped with it: catalog entries and clears silently missing from the
/// retained catalog, for good (the service publishes an entry only when it changes). The pump
/// keeps them, and hands them to the next connection.
#[tokio::test(flavor = "multi_thread")]
async fn what_was_queued_when_the_connection_dropped_is_sent_on_the_next() {
    const QUEUED: usize = 6;
    let broker = FakeBroker::start_with_receive_max(2).await;
    let relay = Relay::start(broker.address()).await;
    let mut options = MqttOptions::new("replay", "127.0.0.1", relay.port);
    options.set_keep_alive(Duration::from_secs(5));
    let (client, events) = AsyncClient::new(options, 10);
    let (_pump, mut incoming) = Pump::start(events, OnError::Retry);
    let connected = timeout(Duration::from_secs(10), incoming.recv()).await;
    assert!(
        matches!(connected, Ok(Some(PumpEvent::Connected))),
        "the pump never connected"
    );

    // Two publishes go in flight, their acks held; the rest wait in the request channel.
    broker.hold_acks();
    let topics: Vec<String> = (0..QUEUED).map(|i| format!("NoHang/replay/{i}")).collect();
    for topic in &topics {
        client
            .try_publish(topic.clone(), QoS::AtLeastOnce, true, "x")
            .expect("queue a publish");
    }
    let held = broker
        .wait_until(Duration::from_secs(5), |b| b.held_acks() == 2)
        .await;
    assert!(held, "the broker is not holding two acks");

    relay.cut();
    let reconnected = timeout(Duration::from_secs(10), async {
        loop {
            if let Some(PumpEvent::Connected) | None = incoming.recv().await {
                break;
            }
        }
    })
    .await;
    assert!(reconnected.is_ok(), "the pump never reconnected");
    broker.release_acks();

    // Each queued publish arrives after the reconnect; the two in flight at the drop arrive again.
    let arrived = |b: &FakeBroker| {
        topics
            .iter()
            .enumerate()
            .filter(|(i, t)| b.received_on(t).len() >= if *i < 2 { 2 } else { 1 })
            .count()
    };
    broker
        .wait_until(Duration::from_secs(10), |b| arrived(b) == QUEUED)
        .await;
    let missing: Vec<&String> = topics
        .iter()
        .enumerate()
        .filter(|(i, t)| broker.received_on(t).len() < if *i < 2 { 2 } else { 1 })
        .map(|(_, t)| t)
        .collect();
    assert!(
        missing.is_empty(),
        "{} of the {QUEUED} publishes queued or in flight when the connection dropped were never sent on the \
         next one: {missing:?}",
        missing.len()
    );
}

/// What a pump keeps for the next connection holds the last retained publish per topic and
/// every other request, in order: a flapping broker cannot grow it past the proxy's state.
#[test]
fn the_replay_keeps_the_last_retained_publish_per_topic() {
    use rumqttc::v5::mqttbytes::v5::{Filter, Subscribe};
    let publish = |topic: &str, payload: &str, retain: bool| {
        let mut p = Publish::new(topic, QoS::AtLeastOnce, payload.to_string(), None);
        p.retain = retain;
        Request::Publish(p)
    };
    let mut requests: VecDeque<Request> = [
        publish("A", "1", true),
        publish("E", "removed", false),
        publish("A", "2", true),
        Request::Subscribe(Subscribe::new(Filter::new("S", QoS::AtLeastOnce), None)),
        publish("B", "1", true),
        publish("E", "removed", false),
    ]
    .into_iter()
    .collect();
    coalesce_retained(&mut requests);
    let kept: Vec<String> = requests
        .iter()
        .map(|r| match r {
            Request::Publish(p) => format!(
                "{}={}{}",
                String::from_utf8_lossy(&p.topic),
                String::from_utf8_lossy(&p.payload),
                if p.retain { "" } else { " (event)" }
            ),
            Request::Subscribe(s) => format!("subscribe {}", s.filters[0].path),
            other => format!("{other:?}"),
        })
        .collect();
    assert_eq!(
        kept,
        [
            "E=removed (event)",
            "A=2",
            "subscribe S",
            "B=1",
            "E=removed (event)"
        ]
    );
}

/// Wait until `log` holds at least `n` records that `count` picks, or `within` passes.
async fn wait_for_records(
    log: &crate::test_log::Capture,
    n: usize,
    within: Duration,
    count: impl Fn(&crate::test_log::Record) -> bool,
) {
    let deadline = Instant::now() + within;
    while log.records().iter().filter(|r| count(r)).count() < n && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A broker outage as the proxy's pump sees it (Store logging policy: an external outage is an
/// INFO when it starts, one WARN per episode past a threshold, and an INFO with its duration on
/// recovery; no per-attempt chatter at INFO). A few seconds' outage is no WARN at all, however
/// many attempts fail; only its first failed attempt is an INFO, the rest DEBUG; the recovery says
/// how long it lasted and how many attempts it took. Current-thread runtime: the pump's task logs
/// on this thread, into the capture.
#[tokio::test]
async fn a_short_broker_outage_is_info_and_its_recovery_says_how_long() {
    let (log, _capture) = crate::test_log::capture();
    let broker = FakeBroker::start().await;
    let relay = Relay::start(broker.address()).await;
    let port = relay.port;
    let mut options = MqttOptions::new("outage", "127.0.0.1", port);
    options.set_keep_alive(Duration::from_secs(5));
    let (_client, events) = AsyncClient::new(options, 10);
    let (_pump, mut incoming) = Pump::start(events, OnError::Retry);
    let connected = timeout(Duration::from_secs(10), incoming.recv()).await;
    assert!(
        matches!(connected, Ok(Some(PumpEvent::Connected))),
        "the pump never connected"
    );

    // The broker goes away: the connection drops, and every reconnect is refused.
    drop(relay);
    let failed = |r: &crate::test_log::Record| {
        matches!(r.kind(), Some("mqtt_connection_error" | "external_failure"))
    };
    wait_for_records(&log, 3, Duration::from_secs(10), failed).await;
    let _relay = Relay::start_on(port, broker.address()).await;
    let reconnected = timeout(Duration::from_secs(10), incoming.recv()).await;
    assert!(
        matches!(reconnected, Ok(Some(PumpEvent::Connected))),
        "the pump never reconnected"
    );

    let records = log.records();
    let attempts = records.iter().filter(|r| failed(r)).count();
    let warns: Vec<_> = records
        .iter()
        .filter(|r| r.level == tracing::Level::WARN)
        .collect();
    let recovered = log.of_kind("external_recovered");
    let down_for_ms = recovered
        .first()
        .and_then(|r| r.field("down_for_ms"))
        .and_then(|ms| ms.parse::<u64>().ok());
    let counted = recovered.first().and_then(|r| r.field("attempts"));
    assert!(
        attempts >= 3
            && warns.is_empty()
            && recovered.len() == 1
            && down_for_ms.is_some_and(|ms| ms >= 1000)
            && counted == Some(attempts.to_string().as_str()),
        "a few seconds' outage ({attempts} failed attempts) logged {} WARN(s) and {} recovery record(s), down_for_ms \
         {down_for_ms:?}, attempts {counted:?}: {records:?}",
        warns.len(),
        recovered.len()
    );
    let at_info: Vec<_> = records
        .iter()
        .filter(|r| failed(r) && r.level == tracing::Level::INFO)
        .collect();
    assert!(
        at_info.len() == 1 && at_info[0].field("attempt") == Some("1"),
        "the outage logged {} of its {attempts} failed attempts at INFO — only its first should be, the rest \
         DEBUG: {at_info:?}",
        at_info.len()
    );
}

/// Outages long enough to warn about, on the outage's own clock: each is one INFO at its first
/// failed attempt, ONE WARN at its first failed attempt past `OUTAGE_WARN_AFTER`, and every other
/// attempt DEBUG, however many follow; its recovery is an INFO with how long it lasted and how many
/// attempts it took; and the next outage is judged afresh.
#[test]
fn an_outage_warns_once_past_its_threshold_and_recovers_with_its_duration() {
    let (log, _capture) = crate::test_log::capture();
    let mut outage = Outage::default();
    let start = std::time::Instant::now();
    let at = |s: u64| start + Duration::from_secs(s);
    let error = "I/O: Connection refused (os error 61)";
    // A two-minute outage, an attempt a second; then a 40-second one.
    for s in 0..=120 {
        outage.failed(&error, at(s));
    }
    outage.connected(at(121));
    for s in 200..=240 {
        outage.failed(&error, at(s));
    }
    outage.connected(at(241));

    let warns = log.at(tracing::Level::WARN);
    let warned_at: Vec<_> = warns
        .iter()
        .map(|w| w.field("down_for_ms").unwrap_or("?"))
        .collect();
    let threshold_ms = OUTAGE_WARN_AFTER.as_millis().to_string();
    assert!(
        warns.len() == 2
            && warns
                .iter()
                .all(|w| w.kind() == Some("external_failure") && w.message == "MQTT broker unreachable; still retrying")
            && warned_at == [threshold_ms.as_str(); 2],
        "two outages past the {} s threshold logged {} WARN(s), at down_for_ms {warned_at:?} — one each, at the \
         threshold, was expected: {warns:?}",
        OUTAGE_WARN_AFTER.as_secs(),
        warns.len()
    );
    let recovered: Vec<_> = log
        .of_kind("external_recovered")
        .iter()
        .map(|r| {
            format!(
                "{} ms, {} attempts",
                r.field("down_for_ms").unwrap_or("?"),
                r.field("attempts").unwrap_or("?")
            )
        })
        .collect();
    assert_eq!(
        recovered,
        ["121000 ms, 121 attempts", "41000 ms, 41 attempts"],
        "the recoveries' durations and attempt counts"
    );
    let attempts = log.of_kind("mqtt_connection_error");
    let at_info: Vec<_> = attempts
        .iter()
        .filter(|r| r.level == tracing::Level::INFO)
        .map(|r| r.field("attempt").unwrap_or("?"))
        .collect();
    let at_debug = attempts
        .iter()
        .filter(|r| r.level == tracing::Level::DEBUG)
        .count();
    assert!(
        at_info == ["1", "1"] && at_debug == 158,
        "of 162 failed attempts in two outages, {} were logged at INFO (attempts {:?}…) and {at_debug} at DEBUG — \
         one INFO per outage, its first, and the other 158 at DEBUG (two are the WARNs) were expected",
        at_info.len(),
        &at_info[..at_info.len().min(5)]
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
        assert!(
            broker
                .wait_for_subscription(&active, Duration::from_secs(10))
                .await,
            "the probe never subscribed"
        );
        assert!(broker.send(&active, "true"), "the probe is not connected");
    };
    tokio::select! {
        r = &mut probe => panic!("the probe ended before it was handed a value: {r:?}"),
        () = driver => {}
    }
    let read = tokio::time::timeout(Duration::from_secs(5), &mut probe).await;
    assert!(
        matches!(&read, Ok(Ok(Some(v))) if v == "true"),
        "the probe read {read:?}"
    );
}

const REALM: &str = "NoHangCleanup";
const RETIRED: &str = "retired-proxy";
/// More retained entries than the cleanup's 64-slot request channel holds.
const ENTRIES: usize = 100;

fn retired_topics() -> Vec<String> {
    (0..ENTRIES)
        .map(|i| topics::service_topic(REALM, "_nohang-test._tcp", &format!("entry-{i}"), RETIRED))
        .collect()
}

/// Once the cleanup has subscribed: hold the broker's acks, and hand it the retired id's entries
/// (the fake broker does not replay retained messages, so it sends them as a broker would).
async fn hand_over_entries(broker: &FakeBroker, entries: &[String]) {
    let subscribed = broker
        .wait_for_subscription(
            &topics::active_topic(REALM, RETIRED),
            Duration::from_secs(10),
        )
        .await;
    assert!(subscribed, "the cleanup never subscribed");
    broker.hold_acks();
    for topic in entries {
        assert!(
            broker.send(topic, r#"{"name":"x"}"#),
            "the cleanup is not connected"
        );
    }
}

fn clears_arrived(broker: &FakeBroker, entries: &[String]) -> usize {
    broker
        .received()
        .iter()
        .filter(|m| m.retain && m.payload.is_empty() && entries.contains(&m.topic))
        .count()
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
