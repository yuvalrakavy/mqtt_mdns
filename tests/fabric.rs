//! Integration tests: real broker (localhost:1883) + the proxy binary + a real
//! in-test mDNS peer (second mdns-sd instance — the design-probe pattern).
//!
//! Isolation: every test runs in its own realm (unique per process+counter) and
//! uses its own throwaway service type, so a shared broker and a shared LAN are
//! safe. Tests assume a broker at localhost:1883 and fail loudly without one.

use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use rumqttc::v5::mqttbytes::v5::Packet;
use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::{AsyncClient, Event, MqttOptions};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{timeout, Instant};

const BROKER: &str = "localhost";

static REALM_COUNTER: AtomicU32 = AtomicU32::new(0);

fn unique_realm() -> String {
    format!("MdnsT{}n{}", std::process::id(), REALM_COUNTER.fetch_add(1, Ordering::SeqCst))
}

/// The interface the proxy under test serves (same selection rule as the binary).
fn test_interface() -> String {
    let mut names: Vec<String> = Vec::new();
    for ia in if_addrs::get_if_addrs().expect("if_addrs") {
        if ia.is_loopback() {
            continue;
        }
        if matches!(ia.addr, if_addrs::IfAddr::V4(_)) && !names.contains(&ia.name) {
            names.push(ia.name.clone());
        }
    }
    names.into_iter().next().expect("no usable interface for tests")
}

struct Proxy {
    child: Child,
}

impl Proxy {
    fn spawn(realm: &str, proxy_id: &str) -> Proxy {
        let child = Command::new(env!("CARGO_BIN_EXE_mqtt_mdns"))
            .args([
                BROKER,
                "--realm",
                realm,
                "--proxy-id",
                proxy_id,
                "--interface",
                &test_interface(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn mqtt_mdns");
        Proxy { child }
    }

    /// Hard kill: no clean disconnect, so the broker fires the last-will.
    fn kill_hard(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    /// Graceful stop (ctrl-c equivalent).
    fn interrupt_and_wait(&mut self) {
        let _ = Command::new("kill").args(["-INT", &self.child.id().to_string()]).status();
        let _ = self.child.wait();
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Test-side MQTT client: pump task feeds incoming publishes into a channel.
/// The pump re-subscribes every tracked filter on each ConnAck — rumqttc
/// auto-reconnects with clean-start, so a silent broker bounce would otherwise
/// leave the Bus deaf (which is exactly how the proxy itself handles it too).
struct Bus {
    client: AsyncClient,
    rx: mpsc::UnboundedReceiver<(String, Vec<u8>, bool)>,
    filters: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    _pump: tokio::task::JoinHandle<()>,
}

impl Bus {
    async fn connect(tag: &str) -> Bus {
        let client_id =
            format!("fabric-test-{tag}-{}-{}", std::process::id(), REALM_COUNTER.load(Ordering::SeqCst));
        let mut options = MqttOptions::new(client_id, BROKER, 1883);
        options.set_keep_alive(Duration::from_secs(5));
        let (client, mut eventloop) = AsyncClient::new(options, 64);
        let (tx, rx) = mpsc::unbounded_channel();
        let filters = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let pump_client = client.clone();
        let pump_filters = filters.clone();
        let pump = tokio::spawn(async move {
            loop {
                match eventloop.poll().await {
                    Ok(Event::Incoming(Packet::ConnAck(_))) => {
                        let current: Vec<String> = pump_filters.lock().unwrap().clone();
                        for filter in current {
                            let _ = pump_client.subscribe(filter, QoS::AtLeastOnce).await;
                        }
                    }
                    Ok(Event::Incoming(Packet::Publish(p))) => {
                        let topic = String::from_utf8_lossy(&p.topic).into_owned();
                        if tx.send((topic, p.payload.to_vec(), p.retain)).is_err() {
                            break;
                        }
                    }
                    Ok(_) => {}
                    Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
                }
            }
        });
        Bus { client, rx, filters, _pump: pump }
    }

    async fn subscribe(&self, filter: &str) {
        self.filters.lock().unwrap().push(filter.to_string());
        self.client.subscribe(filter, QoS::AtLeastOnce).await.expect("subscribe");
        // Give the broker a beat to process before retained state matters.
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    async fn publish_retained(&self, topic: &str, payload: &[u8]) {
        self.client
            .publish(topic, QoS::AtLeastOnce, true, payload.to_vec())
            .await
            .expect("publish");
    }

    /// Wait for a message matching `pred`, draining others.
    async fn wait_for(
        &mut self,
        what: &str,
        window: Duration,
        mut pred: impl FnMut(&str, &[u8]) -> bool,
    ) -> (String, Vec<u8>) {
        let deadline = Instant::now() + window;
        loop {
            let now = Instant::now();
            assert!(now < deadline, "timed out waiting for {what}");
            match timeout(deadline - now, self.rx.recv()).await {
                Ok(Some((topic, payload, _retain))) => {
                    if pred(&topic, &payload) {
                        return (topic, payload);
                    }
                }
                Ok(None) => panic!("bus closed while waiting for {what}"),
                Err(_) => panic!("timed out waiting for {what}"),
            }
        }
    }

    /// Assert nothing matching `pred` arrives within `window`.
    async fn expect_silence(
        &mut self,
        what: &str,
        window: Duration,
        mut pred: impl FnMut(&str, &[u8]) -> bool,
    ) {
        let deadline = Instant::now() + window;
        loop {
            let now = Instant::now();
            if now >= deadline {
                return;
            }
            if let Ok(Some((topic, payload, _))) = timeout(deadline - now, self.rx.recv()).await {
                assert!(!pred(&topic, &payload), "unexpected {what}: {topic}");
            }
        }
    }
}

async fn wait_active(bus: &mut Bus, realm: &str, proxy: &str, value: &str) {
    let topic = format!("{realm}/Active/{proxy}");
    bus.wait_for(&format!("{topic}={value}"), Duration::from_secs(20), |t, p| {
        t == topic && p == value.as_bytes()
    })
    .await;
}

fn publish_request_json(name: &str, port: u16, addr: &str, gates: &[(&str, &str)]) -> Vec<u8> {
    let gates: Vec<serde_json::Value> = gates
        .iter()
        .map(|(t, v)| serde_json::json!({"topic": t, "value": v}))
        .collect();
    serde_json::to_vec(&serde_json::json!({
        "name": name,
        "port": port,
        "addrs": [addr],
        "txt": {"origin": "fabric-test"},
        "gates": gates,
    }))
    .unwrap()
}

/// Verification: proxy liveness LWT — true after connect, false via last-will
/// on hard kill.
#[tokio::test]
async fn liveness_lwt() {
    let realm = unique_realm();
    let mut bus = Bus::connect("lwt").await;
    bus.subscribe(&format!("{realm}/Active/+")).await;

    let mut proxy = Proxy::spawn(&realm, "p1");
    wait_active(&mut bus, &realm, "p1", "true").await;

    proxy.kill_hard();
    wait_active(&mut bus, &realm, "p1", "false").await;
}

/// Verification: interest → catalog round-trip against a real mDNS peer, then
/// goodbye → catalog clear + graceful removal event.
#[tokio::test]
async fn interest_catalog_roundtrip() {
    let realm = unique_realm();
    let ty = "_itestrt._tcp";
    let mut bus = Bus::connect("rt").await;
    bus.subscribe(&format!("{realm}/Active/+")).await;
    bus.subscribe(&format!("{realm}/Service/#")).await;
    bus.subscribe(&format!("{realm}/Event/#")).await;

    let _proxy = Proxy::spawn(&realm, "p1");
    wait_active(&mut bus, &realm, "p1", "true").await;

    // Real mDNS peer advertises a service.
    let peer = ServiceDaemon::new().expect("peer daemon");
    let info = ServiceInfo::new(
        &format!("{ty}.local."),
        "Roundtrip Speaker",
        "rt-speaker.local.",
        "10.99.1.2",
        7000,
        std::collections::HashMap::from([("k".to_string(), "v".to_string())]),
    )
    .expect("peer info");
    let fullname = info.get_fullname().to_string();
    peer.register(info).expect("peer register");

    // Declare interest; expect the catalog entry.
    bus.publish_retained(&format!("{realm}/Interest/{ty}/test-consumer"), b"{}").await;
    let service_prefix = format!("{realm}/Service/{ty}/");
    let (topic, payload) = bus
        .wait_for("catalog entry", Duration::from_secs(20), |t, p| {
            t.starts_with(&service_prefix) && t.ends_with("/p1") && !p.is_empty()
        })
        .await;
    let entry: serde_json::Value = serde_json::from_slice(&payload).unwrap();
    assert_eq!(entry["name"], "Roundtrip Speaker");
    assert_eq!(entry["port"], 7000);
    assert!(entry["addrs"].as_array().unwrap().iter().any(|a| a == "10.99.1.2"));
    assert_eq!(entry["txt"]["k"], "v");
    assert!(topic.contains("Roundtrip Speaker"), "instance key in topic: {topic}");

    // Goodbye → retained clear + graceful event (after the removal debounce).
    peer.unregister(&fullname).expect("peer unregister");
    bus.wait_for("catalog clear", Duration::from_secs(20), |t, p| {
        t == topic && p.is_empty()
    })
    .await;
    let event_prefix = format!("{realm}/Event/{ty}/");
    let (_t, event_payload) = bus
        .wait_for("removal event", Duration::from_secs(10), |t, p| {
            t.starts_with(&event_prefix) && !p.is_empty()
        })
        .await;
    let event: serde_json::Value = serde_json::from_slice(&event_payload).unwrap();
    assert_eq!(event["reason"], "removed");
    let _ = peer.shutdown();
}

/// Verification: a publish request reaches real mDNS (verified by an
/// independent browser) AND lands back in the catalog via the proxy's own
/// browse when an interest exists.
#[tokio::test]
async fn publish_to_air_and_catalog() {
    let realm = unique_realm();
    let ty = "_itestpub._tcp";
    let mut bus = Bus::connect("pub").await;
    bus.subscribe(&format!("{realm}/Active/+")).await;
    bus.subscribe(&format!("{realm}/Service/#")).await;

    let _proxy = Proxy::spawn(&realm, "p1");
    wait_active(&mut bus, &realm, "p1", "true").await;

    bus.publish_retained(&format!("{realm}/Interest/{ty}/test-consumer"), b"{}").await;
    bus.publish_retained(
        &format!("{realm}/Publish/{ty}/Fabric%20Svc"),
        &publish_request_json("Fabric Svc", 4321, "10.99.2.3", &[]),
    )
    .await;

    // Independent mDNS browser sees it on the air with the foreign address.
    // NOTE: recv_async, never recv_timeout — a blocking flume recv would starve
    // the single-threaded test runtime (incl. the Bus pump that flushes our own
    // publishes to the broker).
    let observer = ServiceDaemon::new().expect("observer");
    let rx = observer.browse(&format!("{ty}.local.")).expect("browse");
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut on_air = false;
    while Instant::now() < deadline {
        match timeout(deadline - Instant::now(), rx.recv_async()).await {
            Ok(Ok(ServiceEvent::ServiceResolved(ri))) => {
                if ri.get_fullname().starts_with("Fabric Svc.")
                    && ri.get_port() == 4321
                    && ri.get_addresses().iter().any(|a| a.to_ip_addr().to_string() == "10.99.2.3")
                {
                    on_air = true;
                    break;
                }
            }
            Ok(Ok(_)) => {}
            Ok(Err(_)) | Err(_) => break,
        }
    }
    assert!(on_air, "published service never appeared on real mDNS");

    // And it lands in the catalog through the proxy's own browse.
    let service_prefix = format!("{realm}/Service/{ty}/");
    let (_topic, payload) = bus
        .wait_for("catalog entry for fabric-published service", Duration::from_secs(20), |t, p| {
            t.starts_with(&service_prefix) && t.ends_with("/p1") && !p.is_empty()
        })
        .await;
    let entry: serde_json::Value = serde_json::from_slice(&payload).unwrap();
    assert_eq!(entry["name"], "Fabric Svc");
    let _ = observer.shutdown();
}

/// Verification: gate lifecycle — retained-false at subscribe keeps it off the
/// air; flipping the gate registers; falsifying withdraws; recovery re-registers.
#[tokio::test]
async fn gate_lifecycle() {
    let realm = unique_realm();
    let ty = "_itestgate._tcp";
    let gate_topic = format!("{realm}-ext/Owner/Active"); // absolute, outside the realm
    let mut bus = Bus::connect("gate").await;
    bus.subscribe(&format!("{realm}/Active/+")).await;
    bus.subscribe(&format!("{realm}/Service/#")).await;

    // Retained "down" BEFORE the proxy starts: gate must be OFF at evaluation.
    bus.publish_retained(&gate_topic, b"down").await;

    let _proxy = Proxy::spawn(&realm, "p1");
    wait_active(&mut bus, &realm, "p1", "true").await;

    bus.publish_retained(&format!("{realm}/Interest/{ty}/test-consumer"), b"{}").await;
    bus.publish_retained(
        &format!("{realm}/Publish/{ty}/Gated"),
        &publish_request_json("Gated", 5111, "10.99.3.4", &[(&gate_topic, "up")]),
    )
    .await;

    // Gate OFF: no catalog entry should appear.
    let service_prefix = format!("{realm}/Service/{ty}/");
    bus.expect_silence("catalog entry while gate is off", Duration::from_secs(8), |t, p| {
        t.starts_with(&service_prefix) && !p.is_empty()
    })
    .await;

    // Gate ON: service appears.
    bus.publish_retained(&gate_topic, b"up").await;
    let (topic, _) = bus
        .wait_for("catalog entry after gate on", Duration::from_secs(20), |t, p| {
            t.starts_with(&service_prefix) && !p.is_empty()
        })
        .await;

    // Falsify: withdrawn (goodbye propagates back through the catalog).
    bus.publish_retained(&gate_topic, b"down").await;
    bus.wait_for("catalog clear after gate off", Duration::from_secs(20), |t, p| {
        t == topic && p.is_empty()
    })
    .await;

    // Recover: re-advertised without a new request.
    bus.publish_retained(&gate_topic, b"up").await;
    bus.wait_for("catalog entry after gate recovery", Duration::from_secs(20), |t, p| {
        t == topic && !p.is_empty()
    })
    .await;
}

/// Verification: withdrawing the last interest stops browsing and clears the
/// type's catalog entries.
#[tokio::test]
async fn interest_withdrawal_clears_catalog() {
    let realm = unique_realm();
    let ty = "_itestwd._tcp";
    let mut bus = Bus::connect("wd").await;
    bus.subscribe(&format!("{realm}/Active/+")).await;
    bus.subscribe(&format!("{realm}/Service/#")).await;

    let _proxy = Proxy::spawn(&realm, "p1");
    wait_active(&mut bus, &realm, "p1", "true").await;

    let peer = ServiceDaemon::new().expect("peer daemon");
    let info = ServiceInfo::new(
        &format!("{ty}.local."),
        "Withdrawn",
        "wd-host.local.",
        "10.99.4.5",
        6222,
        std::collections::HashMap::<String, String>::new(),
    )
    .expect("peer info");
    peer.register(info).expect("peer register");

    let interest_topic = format!("{realm}/Interest/{ty}/test-consumer");
    bus.publish_retained(&interest_topic, b"{}").await;
    let service_prefix = format!("{realm}/Service/{ty}/");
    let (topic, _) = bus
        .wait_for("catalog entry", Duration::from_secs(20), |t, p| {
            t.starts_with(&service_prefix) && !p.is_empty()
        })
        .await;

    // Withdraw the interest (zero-length retained) → catalog clears even though
    // the service is still on the air.
    bus.publish_retained(&interest_topic, b"").await;
    bus.wait_for("catalog clear on interest withdrawal", Duration::from_secs(15), |t, p| {
        t == topic && p.is_empty()
    })
    .await;
    let _ = peer.shutdown();
}

/// Verification: two proxies in one realm — a single realm-wide publish request
/// is advertised by both; the catalog shows per-proxy origins.
#[tokio::test]
async fn two_proxy_fabric() {
    let realm = unique_realm();
    let ty = "_itesttwo._tcp";
    let mut bus = Bus::connect("two").await;
    bus.subscribe(&format!("{realm}/Active/+")).await;
    bus.subscribe(&format!("{realm}/Service/#")).await;

    let _a = Proxy::spawn(&realm, "pa");
    let _b = Proxy::spawn(&realm, "pb");
    // One pass for BOTH actives: wait_for drains non-matching messages, so two
    // sequential waits would race against the proxies' connect order (whichever
    // connects first gets its Active eaten by the other proxy's wait).
    let topic_a = format!("{realm}/Active/pa");
    let topic_b = format!("{realm}/Active/pb");
    let mut up = std::collections::HashSet::new();
    while up.len() < 2 {
        let (topic, _) = bus
            .wait_for("both proxies active", Duration::from_secs(20), |t, p| {
                (t == topic_a || t == topic_b) && p == b"true"
            })
            .await;
        up.insert(topic);
    }

    bus.publish_retained(&format!("{realm}/Interest/{ty}/test-consumer"), b"{}").await;
    bus.publish_retained(
        &format!("{realm}/Publish/{ty}/Shared"),
        &publish_request_json("Shared", 7333, "10.99.5.6", &[]),
    )
    .await;

    // Both proxies advertise identical data (benign per RFC 6762) and each
    // catalogs the instance under its own origin.
    let service_prefix = format!("{realm}/Service/{ty}/");
    let mut origins = std::collections::HashSet::new();
    while origins.len() < 2 {
        let (topic, _) = bus
            .wait_for("catalog entries from both proxies", Duration::from_secs(30), |t, p| {
                t.starts_with(&service_prefix) && !p.is_empty()
            })
            .await;
        origins.insert(topic.rsplit('/').next().unwrap().to_string());
    }
    assert!(origins.contains("pa") && origins.contains("pb"), "origins: {origins:?}");
}

/// Adversarial: a second proxy with the same id refuses to start while the
/// first holds Active="true", and starts normally once the first is gone.
#[tokio::test]
async fn duplicate_proxy_id_guard() {
    let realm = unique_realm();
    let mut bus = Bus::connect("dup").await;
    bus.subscribe(&format!("{realm}/Active/+")).await;

    let mut first = Proxy::spawn(&realm, "dup1");
    wait_active(&mut bus, &realm, "dup1", "true").await;

    // Second instance with the same id must exit nonzero (after its keepalive
    // re-check window).
    let status = Command::new(env!("CARGO_BIN_EXE_mqtt_mdns"))
        .args([BROKER, "--realm", &realm, "--proxy-id", "dup1", "--interface", &test_interface()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("run duplicate proxy");
    assert!(!status.success(), "duplicate proxy id must refuse to start");

    // After a graceful stop (Active=false), the id is free again.
    first.interrupt_and_wait();
    wait_active(&mut bus, &realm, "dup1", "false").await;
    let mut second = Proxy::spawn(&realm, "dup1");
    wait_active(&mut bus, &realm, "dup1", "true").await;
    second.kill_hard();
}

/// Adversarial: --cleanup clears a retired id's retained Service/ and Active
/// entries.
#[tokio::test]
async fn cleanup_clears_retired_id() {
    let realm = unique_realm();
    let ty = "_itestclean._tcp";
    let bus = Bus::connect("clean").await;

    // Fake retained leftovers of a dead proxy id.
    let service_topic = format!("{realm}/Service/{ty}/Ghost/old-id");
    let active_topic = format!("{realm}/Active/old-id");
    bus.publish_retained(&service_topic, br#"{"name":"Ghost","host":"g.local.","port":1,"addrs":["10.0.0.9"]}"#)
        .await;
    bus.publish_retained(&active_topic, b"false").await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let output = Command::new(env!("CARGO_BIN_EXE_mqtt_mdns"))
        .args([BROKER, "--realm", &realm, "--cleanup", "old-id"])
        .output()
        .expect("run cleanup");
    assert!(output.status.success(), "cleanup failed: {output:?}");

    // A fresh subscriber must see no retained state under the retired id.
    let mut check = Bus::connect("clean2").await;
    check.subscribe(&format!("{realm}/Service/#")).await;
    check.subscribe(&active_topic).await;
    check
        .expect_silence("retained state of retired id", Duration::from_secs(2), |t, p| {
            (t == service_topic || t == active_topic) && !p.is_empty()
        })
        .await;
}

/// Verification: restart sweep — an orphaned retained catalog entry under the
/// proxy's own id, not confirmed by live browse, is cleared with an "expired"
/// event. (Runs ~20 s by design: SWEEP_GRACE is 15 s.)
#[tokio::test]
async fn restart_sweep_clears_orphans() {
    let realm = unique_realm();
    let ty = "_itestsweep._tcp";
    let mut bus = Bus::connect("sweep").await;
    bus.subscribe(&format!("{realm}/Active/+")).await;
    bus.subscribe(&format!("{realm}/Service/#")).await;
    bus.subscribe(&format!("{realm}/Event/#")).await;

    // Orphan retained entry left by a "previous run" of proxy p1.
    let orphan_topic = format!("{realm}/Service/{ty}/Orphan/p1");
    bus.publish_retained(
        &orphan_topic,
        br#"{"name":"Orphan","host":"o.local.","port":2,"addrs":["10.0.0.8"]}"#,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let _proxy = Proxy::spawn(&realm, "p1");
    wait_active(&mut bus, &realm, "p1", "true").await;

    bus.wait_for("orphan cleared by sweep", Duration::from_secs(30), |t, p| {
        t == orphan_topic && p.is_empty()
    })
    .await;
    let event_prefix = format!("{realm}/Event/{ty}/");
    let (_t, payload) = bus
        .wait_for("swept event", Duration::from_secs(10), |t, p| {
            t.starts_with(&event_prefix) && !p.is_empty()
        })
        .await;
    let event: serde_json::Value = serde_json::from_slice(&payload).unwrap();
    assert_eq!(event["reason"], "swept");
}

/// Adversarial: topic-hostile instance names round-trip — discovered from real
/// mDNS into a percent-encoded topic with the raw name authoritative in the
/// payload.
#[tokio::test]
async fn hostile_instance_names_roundtrip() {
    let realm = unique_realm();
    let ty = "_itesthost._tcp";
    let hostile = "Bad/Name+X#100% done";
    let mut bus = Bus::connect("host").await;
    bus.subscribe(&format!("{realm}/Active/+")).await;
    bus.subscribe(&format!("{realm}/Service/#")).await;

    let _proxy = Proxy::spawn(&realm, "p1");
    wait_active(&mut bus, &realm, "p1", "true").await;

    let peer = ServiceDaemon::new().expect("peer daemon");
    let info = ServiceInfo::new(
        &format!("{ty}.local."),
        hostile,
        "hostile-host.local.",
        "10.99.6.7",
        6444,
        std::collections::HashMap::<String, String>::new(),
    )
    .expect("peer info");
    peer.register(info).expect("peer register");

    bus.publish_retained(&format!("{realm}/Interest/{ty}/test-consumer"), b"{}").await;
    let service_prefix = format!("{realm}/Service/{ty}/");
    let (topic, payload) = bus
        .wait_for("hostile-name catalog entry", Duration::from_secs(20), |t, p| {
            t.starts_with(&service_prefix) && t.ends_with("/p1") && !p.is_empty()
        })
        .await;
    // Topic segment is encoded (no raw separators/wildcards)...
    let instance_segment =
        topic.strip_prefix(&service_prefix).unwrap().strip_suffix("/p1").unwrap();
    assert!(!instance_segment.contains('/'), "unencoded '/' in {topic}");
    assert!(!instance_segment.contains('+'), "unencoded '+' in {topic}");
    assert!(!instance_segment.contains('#'), "unencoded '#' in {topic}");
    assert_eq!(instance_segment, "Bad%2FName%2BX%23100%25 done");
    // ...and the payload carries the authoritative raw name.
    let entry: serde_json::Value = serde_json::from_slice(&payload).unwrap();
    assert_eq!(entry["name"], hostile);
    let _ = peer.shutdown();
}

/// Adversarial: multi-gate OR — an untouched gate keeps the service advertised
/// while another is falsified; only all-OFF withdraws; a request update while
/// advertised re-registers with the new content.
#[tokio::test]
async fn multi_gate_or_and_request_update() {
    let realm = unique_realm();
    let ty = "_itestmg._tcp";
    let g1 = format!("{realm}-ext/G1");
    let g2 = format!("{realm}-ext/G2");
    let mut bus = Bus::connect("mg").await;
    bus.subscribe(&format!("{realm}/Active/+")).await;
    bus.subscribe(&format!("{realm}/Service/#")).await;

    // g1 retained-false from the start; g2 never touched (initial-ON).
    bus.publish_retained(&g1, b"down").await;

    let _proxy = Proxy::spawn(&realm, "p1");
    wait_active(&mut bus, &realm, "p1", "true").await;

    bus.publish_retained(&format!("{realm}/Interest/{ty}/test-consumer"), b"{}").await;
    let request_topic = format!("{realm}/Publish/{ty}/MultiGate");
    bus.publish_retained(
        &request_topic,
        &publish_request_json("MultiGate", 6555, "10.99.7.8", &[(&g1, "up"), (&g2, "up")]),
    )
    .await;

    // g2 untouched = ON → advertised despite g1 being off.
    let service_prefix = format!("{realm}/Service/{ty}/");
    let (topic, payload) = bus
        .wait_for("advertised via untouched gate", Duration::from_secs(20), |t, p| {
            t.starts_with(&service_prefix) && !p.is_empty()
        })
        .await;
    let entry: serde_json::Value = serde_json::from_slice(&payload).unwrap();
    assert_eq!(entry["port"], 6555);

    // Falsify g2 → all gates OFF → withdrawn.
    bus.publish_retained(&g2, b"off").await;
    bus.wait_for("withdrawn when all gates off", Duration::from_secs(20), |t, p| {
        t == topic && p.is_empty()
    })
    .await;

    // Recover g1 → advertised again; then UPDATE the request (new port) while
    // advertised → catalog converges on the new content.
    bus.publish_retained(&g1, b"up").await;
    bus.wait_for("re-advertised after recovery", Duration::from_secs(20), |t, p| {
        t == topic && !p.is_empty()
    })
    .await;
    bus.publish_retained(
        &request_topic,
        &publish_request_json("MultiGate", 7666, "10.99.7.8", &[(&g1, "up"), (&g2, "up")]),
    )
    .await;
    bus.wait_for("catalog reflects updated port", Duration::from_secs(25), |t, p| {
        if t != topic || p.is_empty() {
            return false;
        }
        let entry: serde_json::Value = serde_json::from_slice(p).unwrap();
        entry["port"] == 7666
    })
    .await;
}

/// Verification: graceful shutdown leaves the catalog retained (Active=false
/// covers the gap) — a proxy bounce must not make services "disappear".
#[tokio::test]
async fn graceful_shutdown_keeps_catalog() {
    let realm = unique_realm();
    let ty = "_itestgs._tcp";
    let mut bus = Bus::connect("gs").await;
    bus.subscribe(&format!("{realm}/Active/+")).await;
    bus.subscribe(&format!("{realm}/Service/#")).await;

    let mut proxy = Proxy::spawn(&realm, "p1");
    wait_active(&mut bus, &realm, "p1", "true").await;

    let peer = ServiceDaemon::new().expect("peer daemon");
    let info = ServiceInfo::new(
        &format!("{ty}.local."),
        "Survivor",
        "gs-host.local.",
        "10.99.8.9",
        6777,
        std::collections::HashMap::<String, String>::new(),
    )
    .expect("peer info");
    peer.register(info).expect("peer register");

    bus.publish_retained(&format!("{realm}/Interest/{ty}/test-consumer"), b"{}").await;
    let service_prefix = format!("{realm}/Service/{ty}/");
    let (topic, _) = bus
        .wait_for("catalog entry", Duration::from_secs(20), |t, p| {
            t.starts_with(&service_prefix) && !p.is_empty()
        })
        .await;

    // Graceful stop: Active flips to false, but the retained entry survives.
    proxy.interrupt_and_wait();
    wait_active(&mut bus, &realm, "p1", "false").await;
    let mut check = Bus::connect("gs2").await;
    check.subscribe(&topic).await;
    check
        .wait_for("catalog entry still retained after shutdown", Duration::from_secs(5), |t, p| {
            t == topic && !p.is_empty()
        })
        .await;
    let _ = peer.shutdown();
}
