//! The proxy service under saturation (Store no-hang §14.3, mqtt_mdns): the task that polls
//! rumqttc's event loop must never wait on rumqttc's request channel, which only polling drains.

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use mqtt_test_broker::{FakeBroker, QoS};
use rumqttc::v5::{AsyncClient, EventLoop};
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::{Config, Service};
use crate::mdns::Mdns;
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
    let realm = format!(
        "NoHang{}n{}",
        std::process::id(),
        REALMS.fetch_add(1, Ordering::SeqCst)
    );
    let options = crate::mqtt::proxy_options(&broker.address(), &realm, PROXY);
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
/// for good.
#[tokio::test(flavor = "multi_thread")]
async fn shutdown_against_a_stalled_broker_ends_within_its_bound() {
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
