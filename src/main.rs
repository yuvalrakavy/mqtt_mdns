mod error;
mod gates;
mod identity;
mod mdns;
mod mqtt;
mod payload;
mod service;
#[cfg(test)]
mod test_log;
mod topics;

use std::process::ExitCode;

use rumqttc::v5::AsyncClient;
use rustop::opts;
use tokio::signal::unix::{signal, SignalKind};
use tracing::{info, warn};
use tracing_init::types::OnDestinationError;

/// Every exit returns through here, never `process::exit`, so the log guard is always dropped.
#[tokio::main]
async fn main() -> ExitCode {
    let (args, _) = opts! {
        synopsis "MQTT mDNS proxy fabric — cross-subnet mDNS browse/publish over MQTT";
        param mqtt:String, desc: "MQTT broker address host[:port]";
        opt realm:String=String::from("Mdns"), desc: "Realm name (topic root + client-id prefix)";
        opt proxy_id:Option<String>, desc: "Proxy id (default: served interface's IPv4 subnet, e.g. 10.0.2.0-24)";
        opt interface:Option<String>, desc: "Network interface to serve mDNS on (required on multi-NIC hosts)";
        opt cleanup:Option<String>, desc: "Maintenance: clear a retired proxy id's retained entries, then exit";
    }.parse_or_exit();

    // Logging never stops the proxy: a destination that cannot start (an unwritable `logs/`, an
    // unresolvable GELF host) is skipped whatever a `logging.toml` says, and an init error leaves
    // the proxy running without a log. Keep the guard for all of main: dropping it shuts down
    // tracing-init's OpenTelemetry providers (guard.rs), flushing what they hold, so spans and
    // OTLP logs would stop right after startup.
    let logging = tracing_init::TracingInit::builder("mqtt_mdns")
        .log_to_file(true)
        .log_to_gelf_server(true)
        .file_prefix("mdns")
        .file_path("logs")
        .on_destination_error(OnDestinationError::Skip)
        .init();
    match &logging {
        Ok(logging) => println!("Logging: {logging}"),
        Err(e) => eprintln!("Logging did not start, running without it: {e}"),
    }
    println!("{}", get_version());

    if let Err(reason) = topics::validate_realm(&args.realm) {
        eprintln!("Invalid realm name: {reason}");
        return ExitCode::from(2);
    }

    if let Some(old_id) = &args.cleanup {
        match mqtt::cleanup(&args.mqtt, &args.realm, old_id).await {
            Ok(count) => {
                println!("Cleared {count} retained entries of proxy id {old_id:?} in realm {:?}", args.realm);
                return ExitCode::SUCCESS;
            }
            Err(e) => {
                eprintln!("Cleanup failed: {e}");
                return ExitCode::FAILURE;
            }
        }
    }

    let iface = match identity::resolve_interface(args.interface.as_deref()) {
        Ok(iface) => iface,
        Err(reason) => {
            eprintln!("Interface selection failed: {reason}");
            return ExitCode::from(2);
        }
    };
    let proxy_id = args.proxy_id.clone().unwrap_or_else(|| identity::default_proxy_id(&iface));
    info!(kind = "proxy_starting", realm = %args.realm, proxy = %proxy_id,
          interface = %iface.name, "starting");
    println!("Realm {:?}, proxy id {:?}, serving interface {}", args.realm, proxy_id, iface.name);

    if let Err(e) = mqtt::guard_duplicate_id(&args.mqtt, &args.realm, &proxy_id).await {
        tracing::error!(kind = "proxy_id_claimed", proxy = %proxy_id, "refusing to start: {e}");
        eprintln!("{e}");
        return ExitCode::FAILURE;
    }
    info!(kind = "guard_passed", proxy = %proxy_id, "duplicate-id guard passed");

    let mdns = match mdns::Mdns::new(&iface.name) {
        Ok(mdns) => mdns,
        Err(e) => {
            tracing::error!(kind = "mdns_init_failed", "cannot initialize mDNS: {e}");
            eprintln!("Cannot initialize mDNS: {e}");
            return ExitCode::FAILURE;
        }
    };
    info!(kind = "mdns_ready", proxy = %proxy_id, "mDNS daemons ready");

    let options = mqtt::proxy_options(&args.mqtt, &args.realm, &proxy_id);
    // The service's pump polls the event loop in a task of its own, so a full
    // request channel is back-pressure on the service, never a cycle.
    let (client, eventloop) = AsyncClient::new(options, mqtt::REQUEST_CHANNEL);
    let service = service::Service::new(
        service::Config { realm: args.realm.clone(), proxy: proxy_id },
        mdns,
        client,
    );

    // WAIT: service-run, shutdown-signal
    match service.run(eventloop, shutdown_signal()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!(kind = "service_failed", error = %e, "service stopped on an error");
            eprintln!("Service error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// SIGINT (Ctrl-C) or SIGTERM, how systemd and launchd stop a service: either one starts the
/// service's bounded shutdown (`Active=false`, the DISCONNECT), after which main returns.
async fn shutdown_signal() {
    let mut sigterm = match signal(SignalKind::terminate()) {
        Ok(sigterm) => Some(sigterm),
        Err(e) => {
            warn!(
                kind = "signal_handler_unavailable",
                signal = "SIGTERM",
                error = %e,
                "cannot handle SIGTERM; it will end the proxy without its shutdown"
            );
            None
        }
    };
    // WAIT: shutdown-signal
    tokio::select! {
        Ok(()) = tokio::signal::ctrl_c() => {
            info!(kind = "proxy_stop_requested", signal = "SIGINT", "stop requested");
        }
        // WAIT: shutdown-signal
        Some(()) = async { sigterm.as_mut()?.recv().await } => {
            info!(kind = "proxy_stop_requested", signal = "SIGTERM", "stop requested");
        }
        // With neither signal handled, the shutdown never starts: the proxy is stopped by being
        // killed, and the broker's last will says `Active=false`.
        () = std::future::pending() => {}
    }
}

pub fn get_version() -> String {
    format!("mqtt_mdns: {} (built at {})", built_info::PKG_VERSION, built_info::BUILT_TIME_UTC)
}

pub mod built_info {
    include!(concat!(env!("OUT_DIR"), "/built.rs"));
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    /// SIGTERM — how systemd and launchd stop a service — must start the proxy's bounded shutdown
    /// (`Active=false`, the DISCONNECT, the log flushed), as Ctrl-C does. Unhandled, it ends the
    /// process on the spot: this test process included.
    #[tokio::test]
    async fn sigterm_starts_the_shutdown() {
        let signal = super::shutdown_signal();
        tokio::pin!(signal);
        // Its first polls install its handlers.
        tokio::select! {
            () = &mut signal => panic!("the shutdown signal fired before any signal was sent"),
            () = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
        let sent = std::process::Command::new("kill")
            .args(["-TERM", &std::process::id().to_string()])
            .status()
            .expect("run kill");
        assert!(sent.success(), "kill could not signal the test process");
        let fired = tokio::time::timeout(Duration::from_secs(5), &mut signal).await;
        assert!(
            fired.is_ok(),
            "SIGTERM did not start the shutdown within 5 s"
        );
    }
}
