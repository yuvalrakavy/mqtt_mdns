//! Thin wrapper over two mdns-sd daemons.
//!
//! Registrar and browser are SEPARATE daemons deliberately: the proxy must see
//! its own registrations through real mDNS (fabric-published services land in
//! the catalog like native hardware), and two daemons = two responders, the
//! pattern the design probe verified. Both daemons are restricted to the served
//! interface (+ loopback, which mdns-sd enables by default and which keeps
//! same-host proxy pairs testable).

use mdns_sd::{IfKind, Receiver, ServiceDaemon, ServiceEvent, ServiceInfo, MDNS_PORT};
use std::collections::HashMap;
use tracing::warn;

use crate::error::{Error, Result};
use crate::payload::PublishRequest;
use crate::topics::type_domain;

pub struct Mdns {
    registrar: ServiceDaemon,
    browser: ServiceDaemon,
}

impl Mdns {
    pub fn new(interface: &str) -> Result<Self> {
        Mdns::on_port(interface, MDNS_PORT)
    }

    /// Daemons that hear no mDNS at all, for the unit tests' services, which register and browse
    /// nothing: on an OS-assigned port, to which no mDNS datagram — the LAN's or this host's — is
    /// ever addressed. Not loopback-only: mdns-sd binds the wildcard address and joins the mDNS
    /// group on every interface as its daemon starts, before `disable_interface` reaches it.
    #[cfg(test)]
    pub fn isolated(interface: &str) -> Result<Self> {
        Mdns::on_port(interface, 0)
    }

    fn on_port(interface: &str, port: u16) -> Result<Self> {
        let registrar = daemon_on(interface, port)?;
        let browser = daemon_on(interface, port)?;
        Ok(Mdns { registrar, browser })
    }

    /// Register `req` under `ty` (bare type form). Returns the fullname key
    /// needed for unregistration.
    pub fn register(&self, ty: &str, req: &PublishRequest) -> Result<String> {
        let addrs = req
            .addrs
            .iter()
            .map(|a| a.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let txt: HashMap<String, String> =
            req.txt.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let info = ServiceInfo::new(
            &type_domain(ty),
            &req.name,
            &req.host_name(),
            addrs.as_str(),
            req.port,
            txt,
        )
        .map_err(|e| Error::Mdns(format!("building service info for {:?}: {e}", req.name)))?;
        let fullname = info.get_fullname().to_string();
        self.registrar
            .register(info)
            .map_err(|e| Error::Mdns(format!("registering {fullname}: {e}")))?;
        Ok(fullname)
    }

    pub fn unregister(&self, fullname: &str) {
        if let Err(e) = self.registrar.unregister(fullname) {
            warn!(kind = "mdns_unregister_failed", fullname, error = %e, "unregister failed");
        }
    }

    pub fn browse(&self, ty: &str) -> Result<Receiver<ServiceEvent>> {
        self.browser
            .browse(&type_domain(ty))
            .map_err(|e| Error::Mdns(format!("browse {ty}: {e}")))
    }

    pub fn stop_browse(&self, ty: &str) {
        if let Err(e) = self.browser.stop_browse(&type_domain(ty)) {
            warn!(kind = "mdns_stop_browse_failed", ty, error = %e, "stop_browse failed");
        }
    }

    pub fn shutdown(&self) {
        let _ = self.registrar.shutdown();
        let _ = self.browser.shutdown();
    }
}

fn daemon_on(interface: &str, port: u16) -> Result<ServiceDaemon> {
    let daemon = ServiceDaemon::new_with_port(port)
        .map_err(|e| Error::Mdns(format!("creating daemon: {e}")))?;
    daemon
        .disable_interface(IfKind::All)
        .map_err(|e| Error::Mdns(format!("disable interfaces: {e}")))?;
    daemon
        .enable_interface(vec![
            IfKind::Name(interface.to_string()),
            IfKind::LoopbackV4,
            IfKind::LoopbackV6,
        ])
        .map_err(|e| Error::Mdns(format!("enable interface {interface}: {e}")))?;
    Ok(daemon)
}

/// Extract the raw instance name from a fullname like
/// `My Service._raop._tcp.local.` (DNS-SD presentation escapes undone).
pub fn instance_from_fullname(fullname: &str, ty: &str) -> Option<String> {
    let suffix = format!(".{}", type_domain(ty));
    let escaped = fullname.strip_suffix(suffix.as_str())?;
    if escaped.is_empty() {
        return None;
    }
    Some(dns_unescape(escaped))
}

/// Undo DNS presentation-format escaping: `\.` `\\` and `\DDD` (decimal).
fn dns_unescape(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            let next = bytes[i + 1];
            if next.is_ascii_digit() && i + 3 < bytes.len() {
                let digits = &s[i + 1..i + 4];
                if let Ok(code) = digits.parse::<u16>() {
                    if code <= 255 && digits.bytes().all(|b| b.is_ascii_digit()) {
                        out.push(code as u8);
                        i += 4;
                        continue;
                    }
                }
            }
            out.push(next);
            i += 2;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instance_extraction_plain() {
        assert_eq!(
            instance_from_fullname("Kitchen._raop._tcp.local.", "_raop._tcp"),
            Some("Kitchen".to_string())
        );
    }

    #[test]
    fn instance_extraction_with_escaped_dot() {
        assert_eq!(
            instance_from_fullname(r"Room 2\.1._raop._tcp.local.", "_raop._tcp"),
            Some("Room 2.1".to_string())
        );
    }

    #[test]
    fn instance_extraction_rejects_foreign_or_empty() {
        assert_eq!(instance_from_fullname("Kitchen._http._tcp.local.", "_raop._tcp"), None);
        assert_eq!(instance_from_fullname("._raop._tcp.local.", "_raop._tcp"), None);
    }

    #[test]
    fn dns_unescape_forms() {
        assert_eq!(dns_unescape(r"a\.b"), "a.b");
        assert_eq!(dns_unescape(r"a\\b"), r"a\b");
        assert_eq!(dns_unescape(r"a\032b"), "a b");
        assert_eq!(dns_unescape("plain"), "plain");
        // Trailing lone backslash survives without panicking.
        assert_eq!(dns_unescape("a\\"), "a\\");
    }
}
