mod error;
mod gates;
mod identity;
mod mdns;
mod mqtt;
mod payload;
mod service;
mod topics;

use rumqttc::v5::AsyncClient;
use rustop::opts;
use tracing::info;

#[tokio::main]
async fn main() {
    let (args, _) = opts! {
        synopsis "MQTT mDNS proxy fabric — cross-subnet mDNS browse/publish over MQTT";
        param mqtt:String, desc: "MQTT broker address host[:port]";
        opt realm:String=String::from("Mdns"), desc: "Realm name (topic root + client-id prefix)";
        opt proxy_id:Option<String>, desc: "Proxy id (default: served interface's IPv4 subnet, e.g. 10.0.2.0-24)";
        opt interface:Option<String>, desc: "Network interface to serve mDNS on (required on multi-NIC hosts)";
        opt cleanup:Option<String>, desc: "Maintenance: clear a retired proxy id's retained entries, then exit";
    }.parse_or_exit();

    // Keep the guard for all of main: dropping it shuts down tracing-init's OpenTelemetry providers
    // (guard.rs), so spans and OTLP logs would stop right after startup.
    let logging = tracing_init::TracingInit::builder("mqtt_mdns")
        .log_to_file(true)
        .log_to_gelf_server(true)
        .file_prefix("mdns")
        .file_path("logs")
        .init()
        .unwrap();
    println!("Logging: {logging}");
    println!("{}", get_version());

    if let Err(reason) = topics::validate_realm(&args.realm) {
        eprintln!("Invalid realm name: {reason}");
        std::process::exit(2);
    }

    if let Some(old_id) = &args.cleanup {
        match mqtt::cleanup(&args.mqtt, &args.realm, old_id).await {
            Ok(count) => {
                println!("Cleared {count} retained entries of proxy id {old_id:?} in realm {:?}", args.realm);
                return;
            }
            Err(e) => {
                eprintln!("Cleanup failed: {e}");
                std::process::exit(1);
            }
        }
    }

    let iface = match identity::resolve_interface(args.interface.as_deref()) {
        Ok(iface) => iface,
        Err(reason) => {
            eprintln!("Interface selection failed: {reason}");
            std::process::exit(2);
        }
    };
    let proxy_id = args.proxy_id.clone().unwrap_or_else(|| identity::default_proxy_id(&iface));
    info!(kind = "proxy_starting", realm = %args.realm, proxy = %proxy_id,
          interface = %iface.name, "starting");
    println!("Realm {:?}, proxy id {:?}, serving interface {}", args.realm, proxy_id, iface.name);

    if let Err(e) = mqtt::guard_duplicate_id(&args.mqtt, &args.realm, &proxy_id).await {
        tracing::error!(kind = "proxy_id_claimed", proxy = %proxy_id, "refusing to start: {e}");
        eprintln!("{e}");
        std::process::exit(1);
    }
    info!(kind = "guard_passed", proxy = %proxy_id, "duplicate-id guard passed");

    let mdns = match mdns::Mdns::new(&iface.name) {
        Ok(mdns) => mdns,
        Err(e) => {
            tracing::error!(kind = "mdns_init_failed", "cannot initialize mDNS: {e}");
            eprintln!("Cannot initialize mDNS: {e}");
            std::process::exit(1);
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

    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await; // WAIT: ctrl-c
        info!(kind = "proxy_stop_requested", "ctrl-c received");
    };
    // WAIT: service-run
    if let Err(e) = service.run(eventloop, shutdown).await {
        eprintln!("Service error: {e}");
        std::process::exit(1);
    }
}

pub fn get_version() -> String {
    format!("mqtt_mdns: {} (built at {})", built_info::PKG_VERSION, built_info::BUILT_TIME_UTC)
}

pub mod built_info {
    include!(concat!(env!("OUT_DIR"), "/built.rs"));
}
