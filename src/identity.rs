//! Proxy identity: interface selection and default proxy-id derivation.
//!
//! Spec: default id = the served interface's IPv4 subnet, topic-encoded
//! (`10.0.2.0-24`); fallback `{hostname}-{ifname}`; explicit `--proxy-id` wins.
//! Interface default: the single non-loopback candidate — REFUSE with a list on
//! multi-NIC hosts (the interface IS the subnet identity).

use std::net::Ipv4Addr;

#[derive(Debug, Clone)]
pub struct ServedInterface {
    pub name: String,
    /// Primary IPv4 (address, netmask) when present.
    pub v4: Option<(Ipv4Addr, Ipv4Addr)>,
}

/// `10.0.2.7/255.255.255.0` → `10.0.2.0-24`
pub fn subnet_id(addr: Ipv4Addr, netmask: Ipv4Addr) -> String {
    let network = Ipv4Addr::from(u32::from(addr) & u32::from(netmask));
    let prefix_len = u32::from(netmask).count_ones();
    format!("{network}-{prefix_len}")
}

/// Replace topic-hostile characters for the hostname-derived fallback id.
fn sanitize_id(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect()
}

pub fn default_proxy_id(iface: &ServedInterface) -> String {
    match iface.v4 {
        Some((addr, mask)) => subnet_id(addr, mask),
        None => {
            let host = hostname::get()
                .map(|h| h.to_string_lossy().into_owned())
                .unwrap_or_else(|_| "unknown-host".to_string());
            sanitize_id(&format!("{host}-{}", iface.name))
        }
    }
}

/// Enumerate candidate interfaces (non-loopback, deduped by name) and pick the
/// served one: `explicit` if given, otherwise the single candidate.
pub fn resolve_interface(explicit: Option<&str>) -> Result<ServedInterface, String> {
    let if_addrs = if_addrs::get_if_addrs()
        .map_err(|e| format!("cannot enumerate network interfaces: {e}"))?;

    let mut candidates: Vec<ServedInterface> = Vec::new();
    for ia in &if_addrs {
        if ia.is_loopback() {
            continue;
        }
        let v4 = match &ia.addr {
            if_addrs::IfAddr::V4(v4) => Some((v4.ip, v4.netmask)),
            if_addrs::IfAddr::V6(_) => None,
        };
        match candidates.iter_mut().find(|c| c.name == ia.name) {
            Some(existing) => {
                if existing.v4.is_none() {
                    existing.v4 = v4;
                }
            }
            None => candidates.push(ServedInterface { name: ia.name.clone(), v4 }),
        }
    }

    if let Some(name) = explicit {
        return candidates
            .iter()
            .find(|c| c.name == name)
            .cloned()
            .ok_or_else(|| {
                format!(
                    "interface {name:?} not found; candidates: {}",
                    candidate_list(&candidates)
                )
            });
    }

    // Prefer interfaces that actually carry IPv4 when auto-selecting.
    let with_v4: Vec<&ServedInterface> = candidates.iter().filter(|c| c.v4.is_some()).collect();
    match with_v4.as_slice() {
        [only] => Ok((*only).clone()),
        [] => Err(format!(
            "no non-loopback IPv4 interface found; candidates: {}",
            candidate_list(&candidates)
        )),
        _ => Err(format!(
            "multiple candidate interfaces — pass --interface explicitly (the interface IS the \
             subnet identity; guessing wrong is silent misdeployment); candidates: {}",
            candidate_list(&candidates)
        )),
    }
}

fn candidate_list(candidates: &[ServedInterface]) -> String {
    if candidates.is_empty() {
        return "(none)".to_string();
    }
    candidates
        .iter()
        .map(|c| match c.v4 {
            Some((ip, mask)) => format!("{} ({} -> {})", c.name, ip, subnet_id(ip, mask)),
            None => format!("{} (no IPv4)", c.name),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subnet_id_formats() {
        assert_eq!(
            subnet_id("10.0.2.7".parse().unwrap(), "255.255.255.0".parse().unwrap()),
            "10.0.2.0-24"
        );
        assert_eq!(
            subnet_id("192.168.1.130".parse().unwrap(), "255.255.255.128".parse().unwrap()),
            "192.168.1.128-25"
        );
        assert_eq!(
            subnet_id("172.16.5.9".parse().unwrap(), "255.255.0.0".parse().unwrap()),
            "172.16.0.0-16"
        );
    }

    #[test]
    fn fallback_id_is_topic_safe() {
        assert_eq!(sanitize_id("Yuval’s iMac-en0"), "Yuval-s-iMac-en0");
        assert_eq!(sanitize_id("a/b+c#d"), "a-b-c-d");
    }

    #[test]
    fn explicit_interface_not_found_lists_candidates() {
        let err = resolve_interface(Some("definitely-not-an-interface")).unwrap_err();
        assert!(err.contains("not found"), "{err}");
    }
}
