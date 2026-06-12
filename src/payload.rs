//! Contract payloads (JSON).

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::net::IpAddr;

/// A publish gate: the registration is advertised while at least one gate is ON.
/// A gate is ON iff the last message seen on `topic` equals `value` — and ON
/// while the topic has delivered nothing ("not yet falsified"). Gate topics are
/// absolute broker topics, not realm-relative.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Gate {
    pub topic: String,
    pub value: String,
}

/// Retained payload of `{realm}/Publish/{type}/{instance}`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct PublishRequest {
    /// Raw instance name (authoritative; the topic segment is a derived key).
    pub name: String,
    /// mDNS host name; defaults to a name derived from `name` when absent.
    /// A bare label is normalized to `<label>.local.`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    pub port: u16,
    /// Explicit addresses — never inferred (MQTT has no source address).
    pub addrs: Vec<IpAddr>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub txt: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gates: Vec<Gate>,
}

impl PublishRequest {
    /// Validate beyond what serde enforces. Returns a human-readable reason.
    pub fn validate(&self) -> Result<(), String> {
        if self.name.is_empty() {
            return Err("publish request: name must not be empty".into());
        }
        if self.addrs.is_empty() {
            return Err("publish request: addrs must be explicit and non-empty".into());
        }
        if self.port == 0 {
            return Err("publish request: port must not be 0".into());
        }
        for gate in &self.gates {
            if gate.topic.is_empty() || gate.topic.contains(['+', '#']) {
                return Err(format!(
                    "publish request: gate topic {:?} must be a concrete topic (no wildcards)",
                    gate.topic
                ));
            }
        }
        Ok(())
    }

    /// The mDNS hostname to register: explicit `host` (normalized) or derived
    /// from the instance name.
    pub fn host_name(&self) -> String {
        let base = match &self.host {
            Some(h) if !h.is_empty() => h.clone(),
            _ => sanitize_host_label(&self.name),
        };
        if base.ends_with('.') {
            base
        } else if base.ends_with(".local") {
            format!("{base}.")
        } else if base.contains('.') {
            format!("{base}.")
        } else {
            format!("{base}.local.")
        }
    }
}

/// Hostname labels are far more restricted than instance names.
fn sanitize_host_label(name: &str) -> String {
    let label: String = name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' { c } else { '-' })
        .collect();
    let trimmed = label.trim_matches('-');
    if trimmed.is_empty() {
        "service".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Retained payload of `{realm}/Service/{type}/{instance}/{proxy}`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ServiceEntry {
    pub name: String,
    pub host: String,
    pub port: u16,
    pub addrs: Vec<IpAddr>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub txt: BTreeMap<String, String>,
}

/// Non-retained payload of `{realm}/Event/{type}/{instance}/{proxy}`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct RemovalEvent {
    pub reason: RemovalReason,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum RemovalReason {
    /// mDNS reported the instance gone (goodbye or TTL expiry — the mdns layer
    /// does not distinguish them; the removal is debounced either way).
    Removed,
    /// The proxy's startup sweep cleared an inherited entry that live browsing
    /// never confirmed.
    Swept,
    /// The last interest for the type was withdrawn — administrative clear; the
    /// service may well still be on the air.
    Withdrawn,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publish_request_minimal_json() {
        let req: PublishRequest = serde_json::from_str(
            r#"{"name":"My Service","port":2000,"addrs":["10.0.2.7"]}"#,
        )
        .unwrap();
        assert_eq!(req.name, "My Service");
        assert_eq!(req.port, 2000);
        assert_eq!(req.addrs.len(), 1);
        assert!(req.txt.is_empty());
        assert!(req.gates.is_empty());
        assert!(req.validate().is_ok());
        assert_eq!(req.host_name(), "My-Service.local.");
    }

    #[test]
    fn publish_request_full_json() {
        let req: PublishRequest = serde_json::from_str(
            r#"{
                "name": "x",
                "host": "myhost",
                "port": 80,
                "addrs": ["10.0.2.7", "fe80::1"],
                "txt": {"k": "v"},
                "gates": [{"topic": "Foo/Active/me", "value": "true"}]
            }"#,
        )
        .unwrap();
        assert_eq!(req.host_name(), "myhost.local.");
        assert_eq!(req.gates.len(), 1);
        assert!(req.validate().is_ok());
    }

    #[test]
    fn host_normalization() {
        let mut req: PublishRequest =
            serde_json::from_str(r#"{"name":"x","port":1,"addrs":["10.0.0.1"]}"#).unwrap();
        req.host = Some("a.local.".into());
        assert_eq!(req.host_name(), "a.local.");
        req.host = Some("a.local".into());
        assert_eq!(req.host_name(), "a.local.");
        req.host = Some("a.b.c".into());
        assert_eq!(req.host_name(), "a.b.c.");
    }

    #[test]
    fn publish_request_validation_rejects_bad_input() {
        let no_addrs: PublishRequest =
            serde_json::from_str(r#"{"name":"x","port":1,"addrs":[]}"#).unwrap();
        assert!(no_addrs.validate().is_err());

        let wildcard_gate: PublishRequest = serde_json::from_str(
            r#"{"name":"x","port":1,"addrs":["10.0.0.1"],"gates":[{"topic":"a/#","value":"1"}]}"#,
        )
        .unwrap();
        assert!(wildcard_gate.validate().is_err());
    }

    #[test]
    fn removal_event_serialization() {
        assert_eq!(
            serde_json::to_string(&RemovalEvent { reason: RemovalReason::Removed }).unwrap(),
            r#"{"reason":"removed"}"#
        );
        assert_eq!(
            serde_json::to_string(&RemovalEvent { reason: RemovalReason::Swept }).unwrap(),
            r#"{"reason":"swept"}"#
        );
        assert_eq!(
            serde_json::to_string(&RemovalEvent { reason: RemovalReason::Withdrawn }).unwrap(),
            r#"{"reason":"withdrawn"}"#
        );
    }
}
