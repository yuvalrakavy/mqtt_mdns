//! Publish-gate evaluation.
//!
//! Spec rules (2026-06-12):
//! - non-latching: a gate is ON iff the last message seen on its topic equals
//!   its value; a topic that has delivered nothing is ON ("not yet falsified")
//! - advertised while at least one gate is ON (OR); withdrawn when all are OFF
//! - zero gates = durable (always advertised while the request is retained)

use crate::payload::Gate;
use std::collections::HashMap;

/// Last observed payload per gate topic (fabric-level shared view).
pub type GateValues = HashMap<String, String>;

pub fn gate_is_on(gate: &Gate, values: &GateValues) -> bool {
    match values.get(&gate.topic) {
        None => true, // not yet falsified
        Some(observed) => observed == &gate.value,
    }
}

/// Should a request with these gates be advertised right now?
pub fn is_advertised(gates: &[Gate], values: &GateValues) -> bool {
    gates.is_empty() || gates.iter().any(|g| gate_is_on(g, values))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gate(topic: &str, value: &str) -> Gate {
        Gate { topic: topic.into(), value: value.into() }
    }

    fn values(pairs: &[(&str, &str)]) -> GateValues {
        pairs.iter().map(|(t, v)| (t.to_string(), v.to_string())).collect()
    }

    #[test]
    fn zero_gates_is_durable() {
        assert!(is_advertised(&[], &values(&[])));
        assert!(is_advertised(&[], &values(&[("anything", "false")])));
    }

    #[test]
    fn untouched_topic_is_on() {
        assert!(is_advertised(&[gate("a", "true")], &values(&[])));
    }

    #[test]
    fn matching_value_is_on_differing_is_off() {
        let gates = [gate("a", "true")];
        assert!(is_advertised(&gates, &values(&[("a", "true")])));
        assert!(!is_advertised(&gates, &values(&[("a", "false")])));
        // Any differing content counts as falsified, not just "false".
        assert!(!is_advertised(&gates, &values(&[("a", "TRUE")])));
    }

    #[test]
    fn or_across_gates() {
        let gates = [gate("a", "true"), gate("b", "up")];
        // One ON keeps it advertised.
        assert!(is_advertised(&gates, &values(&[("a", "false"), ("b", "up")])));
        assert!(is_advertised(&gates, &values(&[("a", "true"), ("b", "down")])));
        // All OFF withdraws.
        assert!(!is_advertised(&gates, &values(&[("a", "false"), ("b", "down")])));
        // One falsified + one untouched: untouched is ON.
        assert!(is_advertised(&gates, &values(&[("a", "false")])));
    }

    #[test]
    fn non_latching_recovery() {
        let gates = [gate("a", "true")];
        let mut v = values(&[("a", "false")]);
        assert!(!is_advertised(&gates, &v));
        v.insert("a".into(), "true".into());
        assert!(is_advertised(&gates, &v));
    }
}
