mod error;
mod gates;
mod identity;
mod mdns;
mod mqtt;
mod payload;
mod service;
#[cfg(test)]
mod test_log;
#[cfg(test)]
mod test_relay;
mod topics;

use std::process::ExitCode;
use std::time::Duration;

use rumqttc::v5::AsyncClient;
use rustop::opts;
use tokio::signal::unix::{signal, Signal, SignalKind};
use tracing::{info, warn};
use tracing_init::types::OnDestinationError;
use tracing_init::TracingGuard;

/// How long the runtime's end waits for its threads. A thread still in a synchronous call past it
/// — a name lookup, a stalled filesystem — is left behind, and the process exits without it.
const RUNTIME_SHUTDOWN: Duration = Duration::from_secs(1);
/// How long the logging may take to start before the proxy goes on without it. tracing-init
/// bounds its own destinations' starts (opening the log file, resolving the GELF host: 5 s each,
/// then the destination is skipped), so this is past their sum: it catches what tracing-init does
/// synchronously and without a bound — finding and reading `logging.toml`, on a stalled mount.
const LOGGING_START: Duration = Duration::from_secs(15);
/// How long a note on stderr may take to go out before the proxy goes on without waiting for it.
const NOTE_BOUND: Duration = Duration::from_millis(250);

/// What the command line asks for.
struct Options {
    mqtt: String,
    realm: String,
    proxy_id: Option<String>,
    interface: Option<String>,
    cleanup: Option<String>,
}

/// Every exit after the arguments returns through here, never `process::exit`, so the runtime's
/// end is bounded and the log guard is always dropped.
fn main() -> ExitCode {
    // The runtime is built here rather than by `#[tokio::main]`, whose end drops it: dropping a
    // runtime waits, without limit, for every thread still in a synchronous call — a broker host
    // name being resolved (tokio resolves on a blocking thread, which rumqttc's connect timeout
    // abandons but cannot end), the logging's start on a stalled mount — and so would defeat
    // every bound the shutdown keeps. `main` ends it with `shutdown_timeout` (fleet class F1).
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            note(format!("Cannot start the async runtime: {e}"));
            return ExitCode::FAILURE;
        }
    };
    // The stop signals come first (fleet class F3), before any configuration is read or anything
    // is started: from here on SIGINT and SIGTERM take the proxy's own stop path. Tokio's signal
    // driver needs the runtime, hence the runtime before them.
    let (mut stop, unavailable) = {
        let _runtime = runtime.enter();
        StopSignals::register()
    };

    let (args, _) = opts! {
        synopsis "MQTT mDNS proxy fabric — cross-subnet mDNS browse/publish over MQTT";
        param mqtt:String, desc: "MQTT broker address host[:port]";
        opt realm:String=String::from("Mdns"), desc: "Realm name (topic root + client-id prefix)";
        opt proxy_id:Option<String>, desc: "Proxy id (default: served interface's IPv4 subnet, e.g. 10.0.2.0-24)";
        opt interface:Option<String>, desc: "Network interface to serve mDNS on (required on multi-NIC hosts)";
        opt cleanup:Option<String>, desc: "Maintenance: clear a retired proxy id's retained entries, then exit";
    }.parse_or_exit();
    let options = Options {
        mqtt: args.mqtt,
        realm: args.realm,
        proxy_id: args.proxy_id,
        interface: args.interface,
        cleanup: args.cleanup,
    };

    // WAIT: proxy-run
    let (code, logging) = runtime.block_on(proxy(options, &mut stop, unavailable));
    end_runtime(runtime);
    // Last: dropping the guard flushes tracing-init's destinations and shuts down its
    // OpenTelemetry providers, bounded by tracing-init (about 4 s) — what the runtime's end
    // logged included.
    drop(logging);
    code
}

/// A note on stderr for whoever runs the proxy by hand: a reason it will not start, or that it runs
/// without its log. Everything the proxy says goes through tracing — whose destinations drop lines
/// rather than wait — and a note is for what tracing cannot carry (the logging is not running) or
/// a person at a terminal must see (a start refused). It is written on a thread of its own and
/// waited for at most [`NOTE_BOUND`]: a stderr nobody drains, such as a supervisor's pipe that has
/// stopped, holds that thread, never the proxy's start or its stop, and the process's exit ends it.
/// The only output not routed so is the interactive command line's own: rustop's usage and
/// argument errors (`--help`, a bad option; before anything has started), and `--cleanup`'s result,
/// a maintenance command run by hand.
fn note(message: String) {
    let (written, done) = std::sync::mpsc::channel();
    let spawned = std::thread::Builder::new()
        .name("mdns-note".into())
        .spawn(move || {
            use std::io::Write;
            let _ = writeln!(std::io::stderr(), "{message}");
            let _ = written.send(());
        });
    if spawned.is_ok() {
        // WAIT: stderr-note
        let _ = done.recv_timeout(NOTE_BOUND);
    }
}

/// End the runtime within [`RUNTIME_SHUTDOWN`]: its tasks are dropped, and a thread still in a
/// synchronous call is left behind (the process's exit ends it), with one WARN.
fn end_runtime(runtime: tokio::runtime::Runtime) {
    let started = std::time::Instant::now();
    // WAIT: runtime-shutdown
    runtime.shutdown_timeout(RUNTIME_SHUTDOWN);
    if started.elapsed() >= RUNTIME_SHUTDOWN {
        warn!(
            kind = "shutdown_timeout",
            bound_ms = RUNTIME_SHUTDOWN.as_millis() as u64,
            "threads still in a synchronous call at exit (a name lookup, a stalled filesystem); exiting without them"
        );
    }
}

/// Everything after the stop signals: the logging, then the proxy (or `--cleanup`), each phase
/// preempted by a stop. Returns the exit code, and the log guard for `main` to drop last.
async fn proxy(
    options: Options,
    stop: &mut StopSignals,
    unavailable: Vec<(&'static str, std::io::Error)>,
) -> (ExitCode, Option<TracingGuard>) {
    // Starting the logging reads its configuration, opens its file and resolves its log host: the
    // filesystem and a name lookup, which can stall (a hung mount, a resolver that does not
    // answer). tracing-init bounds the destinations' starts itself; the whole start runs on a
    // blocking thread, so that a stop preempts it, under a bound past which the proxy goes on
    // without a log — logging never stops the proxy. A thread stuck there is left to the
    // runtime's bounded end; should it finish later, its subscriber starts then, and its guard is
    // dropped, which stops the OpenTelemetry export.
    // WAIT: stop-signal
    let logging = match start_within(start_logging, LOGGING_START, stop.requested()).await {
        Started::Done(Ok(guard)) => {
            info!(summary = %guard, version = %get_version(), "logging started");
            Some(guard)
        }
        Started::Done(Err(e)) => {
            note(format!("Logging did not start, running without it: {e}"));
            None
        }
        Started::TimedOut => {
            note(format!(
                "Logging did not start within {} s (a stalled filesystem?); running without it",
                LOGGING_START.as_secs()
            ));
            None
        }
        // Nothing is said: there is no log yet to say it in, and the stop must not wait on an
        // output to say it there.
        Started::Stopped => return (ExitCode::SUCCESS, None),
    };
    for (signal, error) in unavailable {
        warn!(
            kind = "signal_handler_unavailable",
            signal,
            error = %error,
            "cannot handle a stop signal; it will end the proxy without its shutdown"
        );
        if logging.is_none() {
            note(format!("Cannot handle {signal} ({error}); it will end the proxy without its shutdown"));
        }
    }
    let code = run(options, stop).await;
    (code, logging)
}

/// How a synchronous start, run by [`start_within`], ended.
enum Started<T> {
    /// It returned.
    Done(Result<T, String>),
    /// It had not returned within its bound; its thread is left behind.
    TimedOut,
    /// A stop signal came first.
    Stopped,
}

/// Run `start` — synchronous, and able to stall in the filesystem — on a blocking thread, giving
/// it up past `bound` or when `stop` fires first.
async fn start_within<T: Send + 'static>(
    start: impl FnOnce() -> Result<T, String> + Send + 'static,
    bound: Duration,
    stop: impl std::future::Future<Output = &'static str>,
) -> Started<T> {
    // WAIT: logging-start
    tokio::select! {
        started = tokio::time::timeout(bound, tokio::task::spawn_blocking(start)) => match started {
            Ok(Ok(result)) => Started::Done(result),
            Ok(Err(e)) => Started::Done(Err(e.to_string())),
            Err(_) => Started::TimedOut,
        },
        _ = stop => Started::Stopped,
    }
}

/// Logging never stops the proxy: a destination that cannot start (an unwritable `logs/`, an
/// unresolvable GELF host, either stuck past tracing-init's 5 s) is skipped whatever a
/// `logging.toml` says, and an init error leaves the
/// proxy running without a log. The guard lives for the rest of the process: dropping it shuts
/// down tracing-init's OpenTelemetry providers (guard.rs), so spans and OTLP logs would stop.
fn start_logging() -> Result<TracingGuard, String> {
    #[cfg(debug_assertions)]
    hold_for_test();
    tracing_init::TracingInit::builder("mqtt_mdns")
        .log_to_file(true)
        .log_to_gelf_server(true)
        .file_prefix("mdns")
        .file_path("logs")
        .on_destination_error(OnDestinationError::Skip)
        .init()
        .map_err(|e| e.to_string())
}

/// A test hook, in debug builds only: `MQTT_MDNS_TEST_LOGGING_GATE` names a file the logging's
/// start reads before tracing-init's own start. The process tests point it at a FIFO they hold,
/// which stands in for what they cannot otherwise make: tracing-init reading `logging.toml` on a
/// stalled mount, a synchronous call that never returns by itself (tracing-init reads only a
/// regular file, so a FIFO as `LOG_CONFIG` is skipped, not read). Unset, it does nothing.
#[cfg(debug_assertions)]
fn hold_for_test() {
    if let Some(gate) = std::env::var_os("MQTT_MDNS_TEST_LOGGING_GATE") {
        let _ = std::fs::read(gate);
    }
}

/// The proxy, or `--cleanup`. A stop during the startup ends it at once; once the service runs, a
/// stop starts its bounded shutdown.
async fn run(options: Options, stop: &mut StopSignals) -> ExitCode {
    if let Err(reason) = topics::validate_realm(&options.realm) {
        warn!(kind = "startup_failed", reason, "invalid realm name; not starting");
        note(format!("Invalid realm name: {reason}"));
        return ExitCode::from(2);
    }

    // `--cleanup` is a maintenance command run by hand: its outcome is for the terminal, on
    // stdout and stderr like the command line's own output (see `note`).
    if let Some(old_id) = &options.cleanup {
        // WAIT: startup-stop
        let cleaned = tokio::select! {
            cleaned = mqtt::cleanup(&options.mqtt, &options.realm, old_id) => cleaned,
            signal = stop.requested() => {
                info!(signal, "stop requested; cleanup interrupted");
                eprintln!("Cleanup interrupted ({signal})");
                return ExitCode::FAILURE;
            }
        };
        return match cleaned {
            Ok(count) => {
                println!(
                    "Cleared {count} retained entries of proxy id {old_id:?} in realm {:?}",
                    options.realm
                );
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("Cleanup failed: {e}");
                ExitCode::FAILURE
            }
        };
    }

    let iface = match identity::resolve_interface(options.interface.as_deref()) {
        Ok(iface) => iface,
        Err(reason) => {
            warn!(kind = "startup_failed", reason, "interface selection failed; not starting");
            note(format!("Interface selection failed: {reason}"));
            return ExitCode::from(2);
        }
    };
    let proxy_id = options
        .proxy_id
        .clone()
        .unwrap_or_else(|| identity::default_proxy_id(&iface));
    info!(kind = "proxy_starting", realm = %options.realm, proxy = %proxy_id,
          interface = %iface.name, "starting");

    // WAIT: startup-stop
    let guarded = tokio::select! {
        guarded = mqtt::guard_duplicate_id(&options.mqtt, &options.realm, &proxy_id) => guarded,
        signal = stop.requested() => {
            info!(signal, "stop requested before the proxy started");
            return ExitCode::SUCCESS;
        }
    };
    if let Err(e) = guarded {
        tracing::error!(kind = "proxy_id_claimed", proxy = %proxy_id, "refusing to start: {e}");
        note(e.to_string());
        return ExitCode::FAILURE;
    }
    info!(kind = "guard_passed", proxy = %proxy_id, "duplicate-id guard passed");

    let mdns = match mdns::Mdns::new(&iface.name) {
        Ok(mdns) => mdns,
        Err(e) => {
            tracing::error!(kind = "mdns_init_failed", "cannot initialize mDNS: {e}");
            note(format!("Cannot initialize mDNS: {e}"));
            return ExitCode::FAILURE;
        }
    };
    info!(kind = "mdns_ready", proxy = %proxy_id, "mDNS daemons ready");

    let mqtt_options = mqtt::proxy_options(&options.mqtt, &options.realm, &proxy_id);
    // The service's pump polls the event loop in a task of its own, so a full
    // request channel is back-pressure on the service, never a cycle.
    let (client, eventloop) = AsyncClient::new(mqtt_options, mqtt::REQUEST_CHANNEL);
    let service = service::Service::new(
        service::Config { realm: options.realm.clone(), proxy: proxy_id },
        mdns,
        client,
    );

    let stopped = async {
        let signal = stop.requested().await;
        info!(signal, "stop requested");
    };
    // WAIT: service-run
    match service.run(eventloop, stopped).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!(kind = "service_failed", error = %e, "service stopped on an error");
            note(format!("Service error: {e}"));
            ExitCode::FAILURE
        }
    }
}

/// SIGINT (Ctrl-C) and SIGTERM — how systemd and launchd stop a service — registered together, as
/// the first thing `main` does (fleet class F3): from then on either one takes the proxy's own
/// stop path — at once during the startup, through the service's bounded shutdown
/// (`Active=false`, the DISCONNECT) once it runs — instead of ending the process on the spot. A
/// signal whose handler cannot be installed keeps its default, and is reported once the logging
/// runs (`signal_handler_unavailable`).
struct StopSignals {
    interrupt: Option<Signal>,
    terminate: Option<Signal>,
}

impl StopSignals {
    /// Install both handlers (in the runtime's context); with the signals that could not be.
    fn register() -> (StopSignals, Vec<(&'static str, std::io::Error)>) {
        let mut unavailable = Vec::new();
        let mut install = |kind: SignalKind, name: &'static str| match signal(kind) {
            Ok(handler) => Some(handler),
            Err(e) => {
                unavailable.push((name, e));
                None
            }
        };
        let interrupt = install(SignalKind::interrupt(), "SIGINT");
        let terminate = install(SignalKind::terminate(), "SIGTERM");
        (StopSignals { interrupt, terminate }, unavailable)
    }

    /// The next stop signal, by name: one delivered since the handlers were installed, or the next
    /// to come. Cancel-safe (tokio's `Signal::recv`), so each phase of the startup races it and
    /// drops it. With neither signal handled it never fires: the proxy is then stopped by being
    /// killed, and the broker's last will says `Active=false`.
    async fn requested(&mut self) -> &'static str {
        let StopSignals { interrupt, terminate } = self;
        // WAIT: stop-signal
        tokio::select! {
            // WAIT: stop-signal
            Some(()) = async { interrupt.as_mut()?.recv().await } => "SIGINT",
            // WAIT: stop-signal
            Some(()) = async { terminate.as_mut()?.recv().await } => "SIGTERM",
            () = std::future::pending::<()>() => "none",
        }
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

    use super::{start_within, Started, StopSignals};

    /// A logging start stuck in a synchronous call — tracing-init reads `logging.toml` without a
    /// bound, so a stalled mount holds it for good — is given up past its bound, and the proxy
    /// goes on without a log: logging never stops the proxy (fleet class F1). (The process tests
    /// cannot stall that read: a FIFO is not a file to tracing-init, and the stalls they can make,
    /// at the log file, tracing-init now bounds itself.)
    #[tokio::test]
    async fn a_logging_start_stuck_in_a_synchronous_call_is_given_up_past_its_bound() {
        let (release, stuck) = std::sync::mpsc::channel::<()>();
        let start = move || -> Result<(), String> {
            let _ = stuck.recv();
            Ok(())
        };
        let started = tokio::time::timeout(
            Duration::from_secs(5),
            start_within(start, Duration::from_millis(200), std::future::pending()),
        )
        .await;
        // The stuck start returns, so this test's runtime does not wait on it at its end.
        drop(release);
        assert!(
            matches!(started, Ok(Started::TimedOut)),
            "a logging start stuck in a synchronous call was not given up within 5 s, past its 200 ms bound — \
             logging stopped the proxy"
        );
    }

    fn signal_self(signal: &str) {
        let sent = std::process::Command::new("kill")
            .args([signal, &std::process::id().to_string()])
            .status()
            .expect("run kill");
        assert!(sent.success(), "kill could not signal the test process");
    }

    /// SIGINT and SIGTERM — how systemd and launchd stop a service — must each start the proxy's
    /// stop path (`Active=false`, the DISCONNECT, the log flushed), handled from the moment they
    /// are registered, before anything waits on them: a signal that arrives during the startup is
    /// not lost, and does not end the process. Unhandled, either ends the process on the spot —
    /// this test process included. One test for both: every handler in the process hears each
    /// signal, so two tests would hear each other's.
    #[tokio::test]
    async fn sigint_and_sigterm_start_the_stop_from_their_registration() {
        let (mut stop, unavailable) = StopSignals::register();
        assert!(
            unavailable.is_empty(),
            "the stop signals could not be handled: {unavailable:?}"
        );
        for (flag, name) in [("-INT", "SIGINT"), ("-TERM", "SIGTERM")] {
            // Sent before anything waits on it.
            signal_self(flag);
            tokio::time::sleep(Duration::from_millis(200)).await;
            let fired = tokio::time::timeout(Duration::from_secs(5), stop.requested()).await;
            assert!(
                fired == Ok(name),
                "{name} did not start the stop within 5 s (got {fired:?})"
            );
        }
    }
}
