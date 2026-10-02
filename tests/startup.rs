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
