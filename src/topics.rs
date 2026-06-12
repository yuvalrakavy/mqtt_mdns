//! Topic contract: construction, validation, parsing and segment encoding.
//!
//! Contract (spec 2026-06-12, contract v2):
//!   {realm}/Active/{proxy}                      proxy liveness (retained, LWT)
//!   {realm}/Interest/{type}/{consumer}          retained browse interest
//!   {realm}/Publish/{type}/{instance}           retained publish request
//!   {realm}/Service/{type}/{instance}/{proxy}   retained discovered instance
//!   {realm}/Event/{type}/{instance}/{proxy}     non-retained removal event
//!
//! `{instance}` segments are percent-encoded derived keys; the authoritative raw
//! name travels in payloads. Encoding is injective ('%' itself is always encoded).

use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};

/// ASCII characters NOT encoded in an `{instance}` topic segment.
/// Everything else (including `%`, `/`, `+`, `#`, controls, and all non-ASCII
/// bytes — percent-encoding always encodes those) is encoded, per spec.
const INSTANCE_SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'.')
    .remove(b'_')
    .remove(b'~')
    .remove(b' ')
    .remove(b'-');

/// Encode a raw mDNS instance name into a topic-safe derived key.
pub fn encode_instance(raw: &str) -> String {
    utf8_percent_encode(raw, INSTANCE_SEGMENT).to_string()
}

/// Realm names are topic roots: topic-safe, no wildcards or separators, and not
/// in the broker-reserved `$` namespace.
pub fn validate_realm(realm: &str) -> Result<(), String> {
    if realm.is_empty() {
        return Err("realm name must not be empty".into());
    }
    if realm.starts_with('$') {
        return Err("realm name must not start with '$' (broker-reserved)".into());
    }
    if let Some(bad) = realm
        .chars()
        .find(|c| matches!(c, '/' | '+' | '#') || c.is_control())
    {
        return Err(format!("realm name contains forbidden character {bad:?}"));
    }
    Ok(())
}

/// Service types are the bare DNS-SD form: `_name._tcp` / `_name._udp`
/// (no domain, no trailing dot, no subtypes in v1).
pub fn validate_type(ty: &str) -> Result<(), String> {
    let stem = ty
        .strip_suffix("._tcp")
        .or_else(|| ty.strip_suffix("._udp"))
        .ok_or_else(|| format!("service type {ty:?} must end with ._tcp or ._udp"))?;
    if !stem.starts_with('_') || stem.len() < 2 {
        return Err(format!("service type {ty:?} must start with an underscore label"));
    }
    if let Some(bad) = stem
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '-')))
    {
        return Err(format!("service type {ty:?} contains forbidden character {bad:?}"));
    }
    Ok(())
}

/// Consumer ids are client-chosen and must be topic-safe.
pub fn validate_consumer(consumer: &str) -> Result<(), String> {
    if consumer.is_empty() {
        return Err("consumer id must not be empty".into());
    }
    if let Some(bad) = consumer
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')))
    {
        return Err(format!("consumer id {consumer:?} contains forbidden character {bad:?}"));
    }
    Ok(())
}

/// The full mDNS browse/registration domain for a bare type.
pub fn type_domain(ty: &str) -> String {
    format!("{ty}.local.")
}

pub fn active_topic(realm: &str, proxy: &str) -> String {
    format!("{realm}/Active/{proxy}")
}

pub fn interest_filter(realm: &str) -> String {
    format!("{realm}/Interest/#")
}

pub fn publish_filter(realm: &str) -> String {
    format!("{realm}/Publish/#")
}

pub fn service_filter(realm: &str) -> String {
    format!("{realm}/Service/#")
}

pub fn service_topic(realm: &str, ty: &str, instance_key: &str, proxy: &str) -> String {
    format!("{realm}/Service/{ty}/{instance_key}/{proxy}")
}

pub fn event_topic(realm: &str, ty: &str, instance_key: &str, proxy: &str) -> String {
    format!("{realm}/Event/{ty}/{instance_key}/{proxy}")
}

/// A parsed contract topic (incoming).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Parsed {
    Interest { ty: String, consumer: String },
    Publish { ty: String, instance_key: String },
    Service { ty: String, instance_key: String, proxy: String },
    Active { proxy: String },
}

/// Parse an incoming topic under `realm`. Returns `None` for topics outside the
/// realm or with an unknown shape (callers WARN as appropriate); type/consumer
/// validation errors are returned as `Some(Err(..))` so they can be logged once.
pub fn parse(realm: &str, topic: &str) -> Option<Result<Parsed, String>> {
    let rest = topic.strip_prefix(realm)?.strip_prefix('/')?;
    let parts: Vec<&str> = rest.split('/').collect();
    let parsed = match parts.as_slice() {
        ["Active", proxy] if !proxy.is_empty() => Ok(Parsed::Active { proxy: proxy.to_string() }),
        ["Interest", ty, consumer] => validate_type(ty)
            .and_then(|()| validate_consumer(consumer))
            .map(|()| Parsed::Interest { ty: ty.to_string(), consumer: consumer.to_string() }),
        ["Publish", ty, instance_key] if !instance_key.is_empty() => validate_type(ty)
            .map(|()| Parsed::Publish { ty: ty.to_string(), instance_key: instance_key.to_string() }),
        ["Service", ty, instance_key, proxy] if !instance_key.is_empty() && !proxy.is_empty() => {
            validate_type(ty).map(|()| Parsed::Service {
                ty: ty.to_string(),
                instance_key: instance_key.to_string(),
                proxy: proxy.to_string(),
            })
        }
        // Event/ is emitted by proxies, never consumed by them.
        ["Event", ..] => return None,
        _ => Err(format!("unrecognized contract topic shape: {topic}")),
    };
    Some(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instance_encoding_keeps_benign_names_readable() {
        assert_eq!(encode_instance("A45E607A3C58@Kitchen"), "A45E607A3C58%40Kitchen");
        assert_eq!(encode_instance("BZm Yuval O"), "BZm Yuval O");
        assert_eq!(encode_instance("plain-name_1.2~x"), "plain-name_1.2~x");
    }

    #[test]
    fn instance_encoding_neutralizes_topic_hostile_characters() {
        assert_eq!(encode_instance("a/b"), "a%2Fb");
        assert_eq!(encode_instance("a+b"), "a%2Bb");
        assert_eq!(encode_instance("a#b"), "a%23b");
        assert_eq!(encode_instance("100%"), "100%25");
        // Control characters are ASCII, hence encoded.
        assert_eq!(encode_instance("a\nb"), "a%0Ab");
    }

    #[test]
    fn instance_encoding_is_injective_on_percent() {
        // Raw "a%2Fb" must not collide with the encoding of "a/b".
        assert_ne!(encode_instance("a%2Fb"), encode_instance("a/b"));
    }

    #[test]
    fn instance_encoding_encodes_unicode() {
        assert_eq!(encode_instance("Yuval’s iMac"), "Yuval%E2%80%99s iMac");
    }

    #[test]
    fn realm_validation() {
        assert!(validate_realm("Mdns").is_ok());
        assert!(validate_realm("My-Realm.2").is_ok());
        assert!(validate_realm("").is_err());
        assert!(validate_realm("$SYS").is_err());
        assert!(validate_realm("a/b").is_err());
        assert!(validate_realm("a+b").is_err());
        assert!(validate_realm("a#b").is_err());
    }

    #[test]
    fn type_validation() {
        assert!(validate_type("_raop._tcp").is_ok());
        assert!(validate_type("_store-probe._udp").is_ok());
        assert!(validate_type("_raop._tcp.").is_err());
        assert!(validate_type("_raop._tcp.local.").is_err());
        assert!(validate_type("raop._tcp").is_err());
        assert!(validate_type("_._tcp").is_err());
        assert!(validate_type("_ra op._tcp").is_err());
    }

    #[test]
    fn consumer_validation() {
        assert!(validate_consumer("airzone-player").is_ok());
        assert!(validate_consumer("store.main_1").is_ok());
        assert!(validate_consumer("").is_err());
        assert!(validate_consumer("a b").is_err());
        assert!(validate_consumer("a/b").is_err());
    }

    #[test]
    fn parse_contract_topics() {
        let realm = "Mdns";
        assert_eq!(
            parse(realm, "Mdns/Active/tlv"),
            Some(Ok(Parsed::Active { proxy: "tlv".into() }))
        );
        assert_eq!(
            parse(realm, "Mdns/Interest/_raop._tcp/airzone-player"),
            Some(Ok(Parsed::Interest { ty: "_raop._tcp".into(), consumer: "airzone-player".into() }))
        );
        assert_eq!(
            parse(realm, "Mdns/Publish/_ht._tcp/panel%2Fmain"),
            Some(Ok(Parsed::Publish { ty: "_ht._tcp".into(), instance_key: "panel%2Fmain".into() }))
        );
        assert_eq!(
            parse(realm, "Mdns/Service/_raop._tcp/Kitchen/tlv"),
            Some(Ok(Parsed::Service {
                ty: "_raop._tcp".into(),
                instance_key: "Kitchen".into(),
                proxy: "tlv".into()
            }))
        );
        // Outside the realm: not ours.
        assert_eq!(parse(realm, "Other/Active/tlv"), None);
        // Realm prefix must be a whole level.
        assert_eq!(parse(realm, "MdnsX/Active/tlv"), None);
        // Events are not consumed.
        assert_eq!(parse(realm, "Mdns/Event/_raop._tcp/Kitchen/tlv"), None);
        // Malformed type surfaces an error (for a single WARN).
        assert!(matches!(parse(realm, "Mdns/Interest/raop/x"), Some(Err(_))));
        // Unknown shape surfaces an error.
        assert!(matches!(parse(realm, "Mdns/Bogus"), Some(Err(_))));
    }
}
