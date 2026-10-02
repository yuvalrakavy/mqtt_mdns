//! The binary's startup, run as a process (Store no-hang 3b): a log destination that cannot start
//! does not stop the proxy. Each run is a bounded child, killed past its deadline.
//!
//! The child is pointed at a `logging.toml` of the test's own (`LOG_CONFIG`) that keeps its GELF
//! on a local socket the test holds, and it exits at its argument check, before any MQTT or mDNS.

use std::net::UdpSocket;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

/// A directory of the test's own, made writable again and removed when it drops.
struct Scratch {
    path: PathBuf,
}

impl Scratch {
    fn new(name: &str) -> Scratch {
        let path = std::env::temp_dir().join(format!("mqtt_mdns-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create the scratch directory");
        Scratch { path }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let cwd = self.path.join("cwd");
        let _ = std::fs::set_permissions(&cwd, std::fs::Permissions::from_mode(0o755));
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// A child process, killed if it is still running when this drops.
struct Bounded {
    child: Option<Child>,
}

impl Drop for Bounded {
    fn drop(&mut self) {
        if let Some(child) = &mut self.child {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Bounded {
    /// Its process id, while it is still running.
    fn running_pid(&mut self) -> Option<u32> {
        let child = self.child.as_mut().expect("the child");
        match child.try_wait().expect("poll the child") {
            None => Some(child.id()),
            Some(_) => None,
        }
    }

    /// Its output, once it exits; `None` if it is still running after `within` (it is then killed).
    fn output_within(mut self, within: Duration) -> Option<Output> {
        let deadline = Instant::now() + within;
        loop {
            let child = self.child.as_mut().expect("the child");
            match child.try_wait().expect("poll the child") {
                Some(_) => {
                    return self
                        .child
                        .take()
                        .expect("the child")
                        .wait_with_output()
                        .ok()
                }
                None if Instant::now() >= deadline => return None,
                None => std::thread::sleep(Duration::from_millis(50)),
            }
        }
    }
}

/// The proxy with `args`, started in `cwd` with the logging configuration at `config`.
fn proxy(args: &[&str], cwd: &Path, config: &Path) -> Bounded {
    let child = Command::new(env!("CARGO_BIN_EXE_mqtt_mdns"))
        .args(args)
        .current_dir(cwd)
        .env("LOG_CONFIG", config)
        .env_remove("LOG_DESTINATION")
        .env_remove("LOG_LEVEL")
        .env_remove("RUST_LOG")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start the proxy");
    Bounded { child: Some(child) }
}

/// The proxy's file log goes to `logs/` under its working directory, and the file destination
/// fails where that cannot be created. Configured to fail on such an error (`on_destination_error
/// = "fail"`, which a deployment's `logging.toml` may say), it must still start, and log to the
/// destinations that did start: logging never stops the proxy, so the binary pins "skip" in code
/// and does not panic on an init error. The argument check that follows logging's start is the
/// sign it got past it; the startup summary names what runs and what was skipped.
#[test]
fn a_log_destination_that_cannot_start_does_not_stop_the_proxy() {
    let scratch = Scratch::new("unwritable-cwd");
    let cwd = scratch.path.join("cwd");
    std::fs::create_dir_all(&cwd).expect("create the working directory");
    std::fs::set_permissions(&cwd, std::fs::Permissions::from_mode(0o555))
        .expect("make the working directory read-only");
    let gelf = UdpSocket::bind("127.0.0.1:0").expect("bind a local GELF sink");
    let config = scratch.path.join("logging.toml");
    let toml = format!(
        "[logging]\ndestination = \"+g\"\non_destination_error = \"fail\"\n\n[logging.gelf]\naddress = \"{}\"\n",
        gelf.local_addr().expect("the GELF sink's address")
    );
    std::fs::write(&config, toml).expect("write the logging configuration");

    let output = proxy(&["127.0.0.1:1", "--realm", "bad/realm"], &cwd, &config)
        .output_within(Duration::from_secs(20))
        .expect("the proxy was still running 20 s after it started");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.code() == Some(2) && stderr.contains("Invalid realm name"),
        "the proxy never reached its argument check — a log destination that could not start stopped it \
         ({}): {stderr}",
        output.status
    );
    let summary = stdout.lines().find(|l| l.starts_with("Logging: "));
    assert!(
        summary.is_some_and(|s| s.contains("gelf(") && s.contains("file(SKIPPED")),
        "the file destination failing stopped the others: the proxy runs with no log at all \
         (summary {summary:?}): {stderr}"
    );
}

/// The UTC date `days` from today as `YYYY-MM-DD`: the date in the file log's name (tracing's
/// daily rolling appender names `mdns.<UTC date>.log`).
fn utc_date(days: i64) -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the clock is past 1970")
        .as_secs() as i64;
    // Days since 1970-01-01 to a civil date (H. Hinnant's algorithm).
    let z = secs.div_euclid(86_400) + days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

fn mkfifo(path: &Path) {
    let made = Command::new("mkfifo")
        .arg(path)
        .status()
        .expect("run mkfifo");
    assert!(made.success(), "mkfifo {} failed", path.display());
}

/// How soon the proxy must end after a stop while its logging is still starting: its runtime's
/// end waits 1 s for the thread stuck in the filesystem, and gives it up.
const STOP_BOUND: Duration = Duration::from_secs(3);

/// A stop while the startup is stuck in the filesystem (fleet classes F1 and F3). The file log is
/// a FIFO with no reader, so opening it — part of starting the logging, which comes first — does
/// not return; tracing-init gives the open up after 5 s, and SIGTERM comes well before that. The
/// proxy must end by its own stop path, taken while the logging is still starting, within
/// `STOP_BOUND` — not once the stuck start returns. That takes three things: the stop signals
/// handled from the first thing `main` does, before the logging configuration is read (unhandled,
/// SIGTERM killed the process); the logging's start preempted by the stop (started on the main
/// thread, it held the stop until tracing-init's bound, and the proxy then went on); and the
/// runtime's end bounded (`shutdown_timeout`: a dropped runtime waits for the stuck thread). The
/// proxy is given an interface that does not exist, so whatever happens it never reaches mDNS; it
/// never reaches MQTT either.
#[test]
fn a_stop_while_the_startup_is_stuck_in_the_filesystem_ends_the_proxy_within_its_bound() {
    let scratch = Scratch::new("stalled-log-file");
    let cwd = scratch.path.join("cwd");
    let logs = cwd.join("logs");
    std::fs::create_dir_all(&logs).expect("create the log directory");
    // Today's file and tomorrow's, in case the date turns while the proxy starts.
    for days in [0, 1] {
        mkfifo(&logs.join(format!("mdns.{}.log", utc_date(days))));
    }
    let gelf = UdpSocket::bind("127.0.0.1:0").expect("bind a local GELF sink");
    let config = scratch.path.join("logging.toml");
    let toml = format!(
        "[logging]\ndestination = \"+g\"\n\n[logging.gelf]\naddress = \"{}\"\n",
        gelf.local_addr().expect("the GELF sink's address")
    );
    std::fs::write(&config, toml).expect("write the logging configuration");

    let mut proxy = proxy(
        &["127.0.0.1:1", "--interface", "nohang-no-such-interface"],
        &cwd,
        &config,
    );
    // A second in: well past the handlers' registration, even on a loaded host, and well before
    // tracing-init gives the open up — so a proxy whose end waited for the stuck start ends at
    // least 4 s after the signal, against `STOP_BOUND`'s 3.
    std::thread::sleep(Duration::from_secs(1));
    let pid = proxy.running_pid().unwrap_or_else(|| {
        panic!(
            "the proxy ended before its stop signal: its startup never stuck on the log file, so this test proves \
             nothing"
        )
    });
    let sent = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("run kill");
    assert!(sent.success(), "kill could not signal the proxy");
    let signalled = Instant::now();

    let output = proxy
        .output_within(Duration::from_secs(20))
        .expect("the proxy was still running 20 s after SIGTERM — a startup stuck in the filesystem held its stop");
    let took = signalled.elapsed();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.code().is_some(),
        "the proxy was killed by SIGTERM ({}): its stop handlers were not registered before its logging started",
        output.status
    );
    assert!(
        output.status.code() == Some(0)
            && stdout.contains("Stop requested (SIGTERM) while the logging was starting"),
        "the proxy did not take the stop while its logging was starting ({}) — the stop waited for the logging's \
         start: {stdout}{stderr}",
        output.status
    );
    assert!(
        took < STOP_BOUND,
        "the proxy ended {} ms after SIGTERM, past its {} ms bound — its end waited for the thread stuck in the \
         filesystem",
        took.as_millis(),
        STOP_BOUND.as_millis()
    );
}

/// The same stalled log file with no stop at all: logging never stops the proxy. tracing-init
/// gives the file's open up after 5 s and skips the file — its own bound, the one at work here
/// (the proxy's own, `LOGGING_START`, is past it: it catches what tracing-init does not bound, and
/// is tested in-process) — and the proxy goes on: here as far as the interface it is given, which
/// does not exist, so it exits 2 there, before any MQTT or mDNS.
#[test]
fn a_log_file_stuck_in_the_filesystem_does_not_stop_the_proxy() {
    let scratch = Scratch::new("stalled-log-file-no-stop");
    let cwd = scratch.path.join("cwd");
    let logs = cwd.join("logs");
    std::fs::create_dir_all(&logs).expect("create the log directory");
    for days in [0, 1] {
        mkfifo(&logs.join(format!("mdns.{}.log", utc_date(days))));
    }
    let gelf = UdpSocket::bind("127.0.0.1:0").expect("bind a local GELF sink");
    let config = scratch.path.join("logging.toml");
    let toml = format!(
        "[logging]\ndestination = \"+g\"\n\n[logging.gelf]\naddress = \"{}\"\n",
        gelf.local_addr().expect("the GELF sink's address")
    );
    std::fs::write(&config, toml).expect("write the logging configuration");

    let output = proxy(
        &["127.0.0.1:1", "--interface", "nohang-no-such-interface"],
        &cwd,
        &config,
    )
    .output_within(Duration::from_secs(30))
    .expect("the proxy was still running 30 s after it started — a log file stuck in the filesystem stopped it");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let summary = stdout.lines().find(|l| l.starts_with("Logging: "));
    assert!(
        output.status.code() == Some(2)
            && summary.is_some_and(|s| s.contains("file(SKIPPED") && s.contains("gelf("))
            && stderr.contains("Interface selection failed"),
        "the proxy did not go on, logging without the stuck file ({}; summary {summary:?}): {stderr}",
        output.status
    );
}
