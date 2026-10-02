//! The binary's startup, run as a process (Store no-hang 3b): a log destination that cannot start
//! does not stop the proxy. Each run is a bounded child, killed past its deadline.
//!
//! The child is pointed at a `logging.toml` of the test's own (`LOG_CONFIG`) that keeps its GELF
//! on a local socket the test holds, and it exits at its argument check, before any MQTT or mDNS.
//! What it says about its start — the logging's summary — goes through tracing, so the tests read
//! it from that socket.

use std::net::UdpSocket;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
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

    /// Its exit status, once it exits; `None` if it is still running after `within` (it is then
    /// killed). Its output is not read.
    fn status_within(mut self, within: Duration) -> Option<std::process::ExitStatus> {
        let deadline = Instant::now() + within;
        loop {
            let child = self.child.as_mut().expect("the child");
            match child.try_wait().expect("poll the child") {
                Some(status) => {
                    self.child = None;
                    return Some(status);
                }
                None if Instant::now() >= deadline => return None,
                None => std::thread::sleep(Duration::from_millis(50)),
            }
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
    launch(args, cwd, config, None, None)
}

/// [`proxy`], its logging's start first reading `gate` (the proxy's test hook) when given, and
/// its standard output and error going to `output` when given (piped to the test otherwise).
fn launch(
    args: &[&str],
    cwd: &Path,
    config: &Path,
    gate: Option<&Path>,
    output: Option<&std::fs::File>,
) -> Bounded {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mqtt_mdns"));
    command
        .args(args)
        .current_dir(cwd)
        .env("LOG_CONFIG", config)
        .env_remove("LOG_DESTINATION")
        .env_remove("LOG_LEVEL")
        .env_remove("RUST_LOG")
        .env_remove("MQTT_MDNS_TEST_LOGGING_GATE")
        .stdin(Stdio::null());
    if let Some(gate) = gate {
        command.env("MQTT_MDNS_TEST_LOGGING_GATE", gate);
    }
    match output {
        Some(output) => command
            .stdout(output.try_clone().expect("share the output pipe"))
            .stderr(output.try_clone().expect("share the output pipe")),
        None => command.stdout(Stdio::piped()).stderr(Stdio::piped()),
    };
    let child = command.spawn().expect("start the proxy");
    Bounded { child: Some(child) }
}

/// The GELF records the proxy sent to `sink`, each as its raw JSON — read once the proxy has
/// exited, so every one it sent is already waiting.
fn gelf_records(sink: &UdpSocket) -> Vec<String> {
    sink.set_read_timeout(Some(Duration::from_millis(500)))
        .expect("bound the GELF sink's reads");
    let mut records = Vec::new();
    let mut buffer = vec![0u8; 65536];
    while let Ok(n) = sink.recv(&mut buffer) {
        records.push(String::from_utf8_lossy(&buffer[..n]).into_owned());
    }
    records
}

/// The logging's summary the proxy logged at its start, from its GELF records.
fn logging_summary(sink: &UdpSocket) -> Option<String> {
    gelf_records(sink)
        .into_iter()
        .find(|record| record.contains("logging started"))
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
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.code() == Some(2) && stderr.contains("Invalid realm name"),
        "the proxy never reached its argument check — a log destination that could not start stopped it \
         ({}): {stderr}",
        output.status
    );
    let summary = logging_summary(&gelf);
    assert!(
        summary.as_deref().is_some_and(|s| s.contains("gelf(") && s.contains("file(SKIPPED")),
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

/// `O_NONBLOCK`, to probe a FIFO for a reader without waiting.
#[cfg(target_os = "macos")]
const O_NONBLOCK: i32 = 0x0004;
#[cfg(target_os = "linux")]
const O_NONBLOCK: i32 = 0o4000;
/// `ENXIO`: a non-blocking open of a FIFO's write end that has no reader.
const ENXIO: i32 = 6;

/// A FIFO's write end, opened once a reader is in its open — the proof that reader began; `None`
/// if none does within `within`. The reader's open then returns, and its read waits for data
/// that never comes for as long as the returned writer stays open; dropping it ends the read.
fn hold_once_read(fifo: &Path, within: Duration) -> Option<std::fs::File> {
    let deadline = Instant::now() + within;
    loop {
        let opened = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(O_NONBLOCK)
            .open(fifo);
        match opened {
            Ok(writer) => return Some(writer),
            Err(e) if e.raw_os_error() == Some(ENXIO) && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10))
            }
            Err(_) => return None,
        }
    }
}

/// A stop while the logging's start is stuck in a synchronous call (fleet classes F1 and F3) —
/// as tracing-init's read of `logging.toml` on a stalled mount would be, a call that never
/// returns by itself. The proxy's test hook (`MQTT_MDNS_TEST_LOGGING_GATE`) makes the start read
/// a FIFO this test holds; the test waits for proof the read began (a reader in the FIFO), sends
/// SIGTERM, and holds the FIFO until the proxy has exited. The proxy must end by its own stop
/// path, within `STOP_BOUND`. That takes three things: the stop signals handled from the first
/// thing `main` does, before the logging starts (unhandled, SIGTERM killed the process); the
/// logging's start preempted by the stop (started on the main thread, it held the stop for good);
/// and the runtime's end bounded (`shutdown_timeout`: a dropped runtime waits for the stuck thread,
/// for good). Nothing here depends on how the test is scheduled. The proxy is given an interface
/// that does not exist, so whatever happens it never reaches mDNS; it never reaches MQTT either.
#[test]
fn a_stop_while_the_startup_is_stuck_in_the_filesystem_ends_the_proxy_within_its_bound() {
    let scratch = Scratch::new("stalled-logging-start");
    let cwd = scratch.path.join("cwd");
    std::fs::create_dir_all(&cwd).expect("create the working directory");
    let gate = scratch.path.join("logging-start-gate");
    mkfifo(&gate);
    let gelf = UdpSocket::bind("127.0.0.1:0").expect("bind a local GELF sink");
    let config = scratch.path.join("logging.toml");
    let toml = format!(
        "[logging]\ndestination = \"+g\"\n\n[logging.gelf]\naddress = \"{}\"\n",
        gelf.local_addr().expect("the GELF sink's address")
    );
    std::fs::write(&config, toml).expect("write the logging configuration");

    let mut proxy = launch(
        &["127.0.0.1:1", "--interface", "nohang-no-such-interface"],
        &cwd,
        &config,
        Some(&gate),
        None,
    );
    let held = hold_once_read(&gate, Duration::from_secs(10))
        .expect("the proxy never began its logging's start (no reader in the gate within 10 s)");
    let pid = proxy
        .running_pid()
        .expect("the proxy ended while its logging's start was held");
    let sent = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("run kill");
    assert!(sent.success(), "kill could not signal the proxy");
    let signalled = Instant::now();

    let output = proxy.output_within(Duration::from_secs(10)).expect(
        "the proxy was still running 10 s after SIGTERM, its logging's start held — its stop waited for a call that \
         never returns",
    );
    let took = signalled.elapsed();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.code().is_some(),
        "the proxy was killed by SIGTERM ({}): its stop handlers were not registered before its logging started",
        output.status
    );
    assert!(
        output.status.code() == Some(0),
        "the proxy did not end by its own stop path ({}): {stderr}",
        output.status
    );
    assert!(
        took < STOP_BOUND,
        "the proxy ended {} ms after SIGTERM, past its {} ms bound",
        took.as_millis(),
        STOP_BOUND.as_millis()
    );
    // Released only now, with the proxy gone.
    drop(held);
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
    let stderr = String::from_utf8_lossy(&output.stderr);
    let summary = logging_summary(&gelf);
    assert!(
        output.status.code() == Some(2)
            && summary.as_deref().is_some_and(|s| s.contains("file(SKIPPED") && s.contains("gelf("))
            && stderr.contains("Interface selection failed"),
        "the proxy did not go on, logging without the stuck file ({}; summary {summary:?}): {stderr}",
        output.status
    );
}

/// An output pipe that has stopped draining, as a supervisor's can: a FIFO with a reader that
/// never reads, filled to capacity, and a blocking write end for the proxy's standard output and
/// error — its first write there waits for good.
struct StalledOutput {
    /// The proxy's end: blocking, so a write to the full pipe waits.
    writer: std::fs::File,
    _reader: std::fs::File,
    _filler: std::fs::File,
}

impl StalledOutput {
    fn new(fifo: &Path) -> StalledOutput {
        mkfifo(fifo);
        let reader = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(O_NONBLOCK)
            .open(fifo)
            .expect("open the output pipe's reader");
        let mut filler = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(O_NONBLOCK)
            .open(fifo)
            .expect("open the output pipe's filler");
        let chunk = [b'x'; 4096];
        loop {
            match std::io::Write::write(&mut filler, &chunk) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("fill the output pipe: {e}"),
            }
        }
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .open(fifo)
            .expect("open the output pipe's writer");
        StalledOutput {
            writer,
            _reader: reader,
            _filler: filler,
        }
    }
}

/// A stop while the logging's start is held, with the proxy's standard output and error stalled
/// (re-review 3, B2): its stop path must not wait on them. Printing that the stop arrived, on a
/// pipe that has stopped draining, held it for good.
#[test]
fn a_stop_while_the_logging_starts_does_not_wait_on_a_stalled_output() {
    let scratch = Scratch::new("stalled-output-stop");
    let cwd = scratch.path.join("cwd");
    std::fs::create_dir_all(&cwd).expect("create the working directory");
    let gate = scratch.path.join("logging-start-gate");
    mkfifo(&gate);
    let output = StalledOutput::new(&scratch.path.join("output"));
    let gelf = UdpSocket::bind("127.0.0.1:0").expect("bind a local GELF sink");
    let config = scratch.path.join("logging.toml");
    let toml = format!(
        "[logging]\ndestination = \"+g\"\n\n[logging.gelf]\naddress = \"{}\"\n",
        gelf.local_addr().expect("the GELF sink's address")
    );
    std::fs::write(&config, toml).expect("write the logging configuration");

    let mut proxy = launch(
        &["127.0.0.1:1", "--interface", "nohang-no-such-interface"],
        &cwd,
        &config,
        Some(&gate),
        Some(&output.writer),
    );
    let held = hold_once_read(&gate, Duration::from_secs(10))
        .expect("the proxy never began its logging's start (no reader in the gate within 10 s)");
    let pid = proxy
        .running_pid()
        .expect("the proxy ended while its logging's start was held");
    let sent = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("run kill");
    assert!(sent.success(), "kill could not signal the proxy");

    let ended = proxy.status_within(Duration::from_secs(10));
    assert!(
        ended.is_some_and(|status| status.code() == Some(0)),
        "the proxy had not ended by its stop path 10 s after SIGTERM ({ended:?}) — its stop waited on an output that \
         has stopped draining"
    );
    drop(held);
}

/// A whole startup with the proxy's standard output and error stalled (re-review 3, B2): the
/// lifecycle messages go through tracing, whose destinations drop lines rather than wait, so the
/// proxy gets as far as the interface it is given — which does not exist — and ends there, and
/// says why in its log. Printing its logging summary on a pipe that has stopped draining held it
/// for good. (A note on stderr for whoever runs it by hand is waited for 250 ms at most.)
#[test]
fn a_startup_whose_output_has_stopped_draining_still_ends() {
    let scratch = Scratch::new("stalled-output-start");
    let cwd = scratch.path.join("cwd");
    std::fs::create_dir_all(&cwd).expect("create the working directory");
    let output = StalledOutput::new(&scratch.path.join("output"));
    let gelf = UdpSocket::bind("127.0.0.1:0").expect("bind a local GELF sink");
    let config = scratch.path.join("logging.toml");
    let toml = format!(
        "[logging]\ndestination = \"+g\"\n\n[logging.gelf]\naddress = \"{}\"\n",
        gelf.local_addr().expect("the GELF sink's address")
    );
    std::fs::write(&config, toml).expect("write the logging configuration");

    let proxy = launch(
        &["127.0.0.1:1", "--interface", "nohang-no-such-interface"],
        &cwd,
        &config,
        None,
        Some(&output.writer),
    );
    let ended = proxy.status_within(Duration::from_secs(20));
    assert!(
        ended.is_some_and(|status| status.code() == Some(2)),
        "the proxy had not ended at its interface check 20 s after it started ({ended:?}) — its startup waited on an \
         output that has stopped draining"
    );
    // In its GELF records: on a first start the file log is skipped here, since tracing-appender
    // reports the missing `logs/` on stderr while opening it, and tracing-init gives that open up.
    let records = gelf_records(&gelf);
    assert!(
        records.iter().any(|record| record.contains("startup_failed")),
        "the proxy ended without saying why in its log (no `startup_failed` among its GELF records: {records:?})"
    );
}
