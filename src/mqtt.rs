//! MQTT plumbing: connection options, the duplicate-id startup guard (probe
//! connection), and the `--cleanup` maintenance mode.

use rumqttc::v5::mqttbytes::v5::{LastWill, Packet};
use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::{AsyncClient, Event, MqttOptions};
use std::time::Duration;
use tokio::time::{timeout, Instant};
use tracing::{info, warn};

use crate::error::{Error, Result};
use crate::topics;

pub const KEEP_ALIVE: Duration = Duration::from_secs(5);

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
    let (client, mut eventloop) = AsyncClient::new(options, 16);
    let topic = topics::active_topic(realm, proxy);
    client
        .subscribe(&topic, QoS::AtLeastOnce)
        .await
        .map_err(|e| Error::Mqtt(format!("probe subscribe: {e}")))?;

    let deadline = Instant::now() + Duration::from_millis(1500);
    let mut result = None;
    loop {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        match timeout(deadline - now, eventloop.poll()).await {
            Ok(Ok(Event::Incoming(Packet::Publish(p)))) => {
                if String::from_utf8_lossy(&p.topic) == topic {
                    result = Some(String::from_utf8_lossy(&p.payload).into_owned());
                    break;
                }
            }
            Ok(Ok(_)) => {}
            Ok(Err(e)) => return Err(Error::Mqtt(format!("probe connection: {e}"))),
            Err(_) => break, // window elapsed with no retained value
        }
    }
    let _ = client.disconnect().await;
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
    let options = probe_options(broker, realm, old_id, "cleanup");
    let (client, mut eventloop) = AsyncClient::new(options, 64);
    client
        .subscribe(topics::service_filter(realm), QoS::AtLeastOnce)
        .await
        .map_err(|e| Error::Mqtt(format!("cleanup subscribe: {e}")))?;
    client
        .subscribe(topics::active_topic(realm, old_id), QoS::AtLeastOnce)
        .await
        .map_err(|e| Error::Mqtt(format!("cleanup subscribe: {e}")))?;

    // Collect retained topics belonging to the retired id.
    let mut to_clear: Vec<String> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        match timeout(deadline - now, eventloop.poll()).await {
            Ok(Ok(Event::Incoming(Packet::Publish(p)))) => {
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
            Ok(Ok(_)) => {}
            Ok(Err(e)) => return Err(Error::Mqtt(format!("cleanup connection: {e}"))),
            Err(_) => break,
        }
    }

    for topic in &to_clear {
        info!(kind = "cleanup_clear", topic, "clearing retained entry");
        client
            .publish(topic.clone(), QoS::AtLeastOnce, true, Vec::<u8>::new())
            .await
            .map_err(|e| Error::Mqtt(format!("cleanup publish: {e}")))?;
    }

    // Drain acks so the publishes actually reach the broker before exit.
    let drain_deadline = Instant::now() + Duration::from_millis(500);
    while Instant::now() < drain_deadline {
        match timeout(drain_deadline - Instant::now(), eventloop.poll()).await {
            Ok(Ok(_)) => {}
            _ => break,
        }
    }
    let _ = client.disconnect().await;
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
mod tests {
    use super::*;

    #[test]
    fn broker_parsing() {
        assert_eq!(broker_host_port("localhost"), ("localhost".into(), 1883));
        assert_eq!(broker_host_port("10.0.1.5:2883"), ("10.0.1.5".into(), 2883));
        // Non-numeric suffix is part of the host (no port given).
        assert_eq!(broker_host_port("host:name"), ("host:name".into(), 1883));
    }
}
