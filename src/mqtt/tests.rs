//! The maintenance connections under saturation (Store no-hang §14.3, mqtt_mdns): `--cleanup`
//! must poll while it publishes its clears, and end within its bound. And the proxy's pump, which
//! keeps one event loop across reconnects.

use std::time::Duration;

use mqtt_test_broker::FakeBroker;

use super::*;
use crate::test_relay::Relay;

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
/// it (`mqtt-backlog-lock`): its WARN and INFO are logged once the lock is released, so that
/// nothing a subscriber does runs under it (tracing-init's destinations no longer block, but the
/// lock does not rely on that).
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

/// Wait for the pump's next `Connected`, past whatever it forwards first.
async fn next_connected(incoming: &mut Incoming, within: Duration) -> Option<PumpEvent> {
    timeout(within, async {
        loop {
            match incoming.recv().await {
                Some(event @ PumpEvent::Connected { .. }) => return Some(event),
                None => return None,
                Some(_) => {}
            }
        }
    })
    .await
    .ok()
    .flatten()
}

/// rumqttc 0.25's clean-up after a failed poll moves every in-flight publish, and every request
/// still queued in its channel, to its `pending` queue — and its next connection clears `pending`,
/// since a clean start has no session to resume. So whatever the proxy had asked for when its
/// connection dropped is lost: catalog entries and clears missing from the retained catalog for
/// good, since the service publishes an entry only when it changes. The pump does not send them
/// again (rumqttc hands them back out of order: see the next test); it names the retained topics
/// they were for in the next `Connected`, for the owner to republish its own state.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_dropped_connection_lost_is_named_to_its_owner_and_not_sent_again() {
    const QUEUED: usize = 6;
    let broker = FakeBroker::start_with_receive_max(2).await;
    let relay = Relay::start(broker.address()).await;
    let mut options = MqttOptions::new("lost", "127.0.0.1", relay.port);
    options.set_keep_alive(Duration::from_secs(5));
    let (client, events) = AsyncClient::new(options, 10);
    let (_pump, mut incoming) = Pump::start(events, OnError::Retry);
    assert!(
        next_connected(&mut incoming, Duration::from_secs(10)).await.is_some(),
        "the pump never connected"
    );

    // Two publishes go in flight, their acks held; the rest wait in the request channel, a
    // non-retained event among them.
    broker.hold_acks();
    let topics: Vec<String> = (0..QUEUED).map(|i| format!("NoHang/lost/{i}")).collect();
    for topic in &topics {
        client
            .try_publish(topic.clone(), QoS::AtLeastOnce, true, "x")
            .expect("queue a publish");
    }
    client
        .try_publish("NoHang/lost/event", QoS::AtLeastOnce, false, "e")
        .expect("queue an event");
    let held = broker
        .wait_until(Duration::from_secs(5), |b| b.held_acks() == 2)
        .await;
    assert!(held, "the broker is not holding two acks");

    relay.cut();
    let reconnected = next_connected(&mut incoming, Duration::from_secs(10)).await;
    let dropped = match reconnected {
        Some(PumpEvent::Connected { dropped }) => dropped,
        _ => panic!("the pump never reconnected"),
    };
    assert!(
        dropped == topics,
        "the reconnect named {dropped:?} as lost — the {QUEUED} retained topics in flight or queued at the drop, and \
         only those, were expected"
    );
    broker.release_acks();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let sent_again: Vec<&String> = topics
        .iter()
        .enumerate()
        .filter(|(i, t)| broker.received_on(t).len() > usize::from(*i < 2))
        .map(|(_, t)| t)
        .collect();
    assert!(
        sent_again.is_empty() && broker.received_on("NoHang/lost/event").is_empty(),
        "the pump sent again what its last connection had not delivered: {sent_again:?}"
    );
}

/// rumqttc 0.25's clean-up after a failed poll hands back the publishes in flight in packet-id
/// order, not in the order they were sent: once the ids have wrapped, a newer publish of a topic
/// comes back ahead of an older one. A pump that sent them again on the next connection, keeping
/// the last per topic, sent the OLDER value last, and the broker kept it as the topic's retained
/// state — a cleared or moved catalog entry restored for good (Store no-hang 3b re-review, D1).
/// The pump sends nothing again: its owner republishes its own state on every CONNACK.
#[tokio::test(flavor = "multi_thread")]
async fn a_newer_retained_value_in_flight_at_a_drop_is_never_overwritten_by_an_older_one() {
    const T: &str = "NoHang/wrap/T";
    let broker = FakeBroker::start_with_receive_max(4).await;
    let relay = Relay::start(broker.address()).await;
    let mut options = MqttOptions::new("wrap", "127.0.0.1", relay.port);
    options.set_keep_alive(Duration::from_secs(5));
    let (client, events) = AsyncClient::new(options, 10);
    let (_pump, mut incoming) = Pump::start(events, OnError::Retry);
    assert!(
        next_connected(&mut incoming, Duration::from_secs(10)).await.is_some(),
        "the pump never connected"
    );

    // Packet ids 1 to 3, acknowledged: the next two publishes take 4 and then, wrapped, 1.
    for i in 0..3 {
        client
            .try_publish(format!("NoHang/wrap/fill{i}"), QoS::AtLeastOnce, false, "x")
            .expect("queue a filler");
    }
    let arrived = broker
        .wait_until(Duration::from_secs(5), |b| b.received().len() == 3)
        .await;
    assert!(arrived, "the fillers never arrived");
    // The client reads their acks.
    tokio::time::sleep(Duration::from_millis(300)).await;
    broker.hold_acks();
    client
        .try_publish(T, QoS::AtLeastOnce, true, "v1-older")
        .expect("queue v1");
    client
        .try_publish(T, QoS::AtLeastOnce, true, "v2-newer")
        .expect("queue v2");
    let in_flight = broker
        .wait_until(Duration::from_secs(5), |b| {
            b.received_on(T).len() == 2 && b.held_acks() == 2
        })
        .await;
    assert!(
        in_flight,
        "the two values were not both in flight with their acks held, so this test proves nothing"
    );

    relay.cut();
    let dropped = match next_connected(&mut incoming, Duration::from_secs(10)).await {
        Some(PumpEvent::Connected { dropped }) => dropped,
        _ => panic!("the pump never reconnected"),
    };
    broker.release_acks();
    // Whatever a pump sends again goes out at once on the new connection.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let last = broker
        .received_on(T)
        .last()
        .map(|m| String::from_utf8_lossy(&m.payload).into_owned());
    assert!(
        last.as_deref() == Some("v2-newer"),
        "after the reconnect the broker's last value on the topic was {last:?}: an older value was sent after the \
         newer one"
    );
    assert!(
        dropped.iter().any(|t| t == T),
        "the reconnect did not name the topic whose values the drop lost, so its owner cannot republish it: \
         {dropped:?}"
    );
}

/// A subscription the connection had not delivered when it dropped is not the pump's to send
/// again: its owner subscribes afresh on every CONNACK, since a clean start keeps none. A pump
/// that kept it sent it again — and kept it again across every connection a flapping broker
/// accepted and dropped before it went out, so the replay grew by every SUBSCRIBE (re-review D2).
#[tokio::test(flavor = "multi_thread")]
async fn a_subscription_queued_at_a_drop_is_not_sent_again_by_the_pump() {
    const FILTER: &str = "NoHang/queued/#";
    let broker = FakeBroker::start_with_receive_max(2).await;
    let relay = Relay::start(broker.address()).await;
    let mut options = MqttOptions::new("queued", "127.0.0.1", relay.port);
    options.set_keep_alive(Duration::from_secs(5));
    let (client, events) = AsyncClient::new(options, 10);
    let (_pump, mut incoming) = Pump::start(events, OnError::Retry);
    assert!(
        next_connected(&mut incoming, Duration::from_secs(10)).await.is_some(),
        "the pump never connected"
    );

    // Two publishes fill the in-flight window, their acks held: the subscription waits behind them.
    broker.hold_acks();
    for topic in ["NoHang/queued/a", "NoHang/queued/b"] {
        client
            .try_publish(topic, QoS::AtLeastOnce, false, "x")
            .expect("queue a publish");
    }
    let held = broker
        .wait_until(Duration::from_secs(5), |b| b.held_acks() == 2)
        .await;
    assert!(held, "the broker is not holding two acks");
    client
        .try_subscribe(FILTER, QoS::AtLeastOnce)
        .expect("queue the subscription");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !broker.subscriptions().iter().any(|f| f == FILTER),
        "the subscription went out past the full window, so this test proves nothing"
    );

    relay.cut();
    let reconnected = next_connected(&mut incoming, Duration::from_secs(10)).await;
    assert!(reconnected.is_some(), "the pump never reconnected");
    broker.release_acks();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !broker.subscriptions().iter().any(|f| f == FILTER),
        "the pump sent again a subscription its last connection had not delivered — its owner subscribes afresh on \
         every CONNACK: {:?}",
        broker.subscriptions()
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
/// many attempts fail; only its first failed attempt is an INFO (`connection_lost`), the rest
/// DEBUG; the recovery, once the new connection proves alive (the broker's first PINGRESP on it),
/// says how long the outage lasted and how many attempts it took. Current-thread runtime: the
/// pump's task logs on this thread, into the capture.
#[tokio::test]
async fn a_short_broker_outage_is_info_and_its_recovery_says_how_long() {
    let (log, _capture) = crate::test_log::capture();
    let broker = FakeBroker::start().await;
    let relay = Relay::start(broker.address()).await;
    let port = relay.port;
    let mut options = MqttOptions::new("outage", "127.0.0.1", port);
    // rumqttc's shortest (v5): the recovery's proof of life comes 5 s after the reconnect.
    options.set_keep_alive(Duration::from_secs(5));
    let (_client, events) = AsyncClient::new(options, 10);
    let (_pump, mut incoming) = Pump::start(events, OnError::Retry);
    let connected = timeout(Duration::from_secs(10), incoming.recv()).await;
    assert!(
        matches!(connected, Ok(Some(PumpEvent::Connected { .. }))),
        "the pump never connected"
    );

    // The broker goes away: the connection drops, and every reconnect is refused.
    drop(relay);
    let failed = |r: &crate::test_log::Record| {
        matches!(r.kind(), Some("connection_lost" | "external_failure"))
    };
    wait_for_records(&log, 3, Duration::from_secs(10), failed).await;
    let _relay = Relay::start_on(port, broker.address()).await;
    let reconnected = timeout(Duration::from_secs(10), incoming.recv()).await;
    assert!(
        matches!(reconnected, Ok(Some(PumpEvent::Connected { .. }))),
        "the pump never reconnected"
    );
    let is_recovery = |r: &crate::test_log::Record| r.kind() == Some("external_recovered");
    wait_for_records(&log, 1, Duration::from_secs(10), is_recovery).await;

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
/// attempt DEBUG, however many follow; its recovery, once a connection proves alive, is an INFO
/// with how long it lasted (to that connection's CONNACK) and how many attempts it took; and the
/// next outage is judged afresh.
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
    outage.alive();
    for s in 200..=240 {
        outage.failed(&error, at(s));
    }
    outage.connected(at(241));
    outage.alive();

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
    let attempts = log.of_kind("connection_lost");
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

/// A broker that accepts every connection and drops it at once — a client id taken over by
/// another client, a broker restarting in a loop — is ONE outage, however many CONNACKs it sends:
/// a CONNACK is not proof the broker is back (re-review D3, fleet class F2). One INFO when it
/// starts, every later attempt DEBUG, one WARN past the threshold, and no recovery while no
/// connection lives. Counting each CONNACK as a recovery logged an INFO pair per cycle, and the
/// outage never reached its WARN.
#[test]
fn a_broker_that_accepts_and_drops_each_connection_is_one_outage() {
    let (log, _capture) = crate::test_log::capture();
    let mut outage = Outage::default();
    let start = std::time::Instant::now();
    let at = |ms: u64| start + Duration::from_millis(ms);
    let error = "MQTT connection closed by the broker";
    // A minute of it: a CONNACK 200 ms after each attempt, then the drop.
    for s in 0..60 {
        outage.failed(&error, at(s * 1000));
        outage.connected(at(s * 1000 + 200));
    }

    let recovered = log.of_kind("external_recovered").len();
    let warns = log.at(tracing::Level::WARN);
    let infos = log.at(tracing::Level::INFO);
    assert!(
        recovered == 0 && warns.len() == 1 && infos.len() == 1,
        "a broker that accepted and dropped 60 connections in a minute logged {recovered} recoveries, {} WARN(s) and \
         {} INFO(s) — one outage was expected: one INFO, one WARN, no recovery; the first records: {:?}",
        warns.len(),
        infos.len(),
        &log.records()[..log.records().len().min(4)]
    );
    let (info, warn) = (&infos[0], &warns[0]);
    assert!(
        info.kind() == Some("connection_lost")
            && warn.kind() == Some("external_failure")
            && warn.field("attempts") == Some("31")
            && warn.field("down_for_ms") == Some("30000"),
        "the outage's INFO and WARN: {info:?}, {warn:?} — `connection_lost`, then `external_failure` with its \
         attempts and duration, were expected"
    );

    // Then a connection lives: the broker answers its keep-alive.
    outage.alive();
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
        ["59200 ms, 60 attempts"],
        "the outage's end, once a connection proved alive"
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
