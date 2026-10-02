//! The maintenance connections under saturation (Store no-hang §14.3, mqtt_mdns): `--cleanup`
//! must poll while it publishes its clears, and end within its bound.

use std::time::Duration;

use mqtt_test_broker::FakeBroker;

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
