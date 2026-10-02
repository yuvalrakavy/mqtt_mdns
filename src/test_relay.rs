//! Test-only: a TCP relay between a client and a broker that a test can cut, as a network fault
//! would: the client sees its connection drop, and reconnects through the relay.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

/// The connections a relay takes at most. It then stops listening: a client that reconnects in a
/// loop (a pump whose pacing regressed) is refused by the operating system from then on, and
/// leaves no TIME_WAIT socket behind for each attempt — an uncapped spin can use up the host's
/// ephemeral ports, under every other test on it.
pub const RELAY_CAP: usize = 100;

pub struct Relay {
    pub port: u16,
    links: Arc<Mutex<Vec<JoinHandle<()>>>>,
    task: JoinHandle<()>,
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
        self.cut();
    }
}

impl Relay {
    pub async fn start(upstream: String) -> Relay {
        Relay::start_on(0, upstream).await
    }

    /// A relay on `port` (0: an ephemeral one) — the port of a relay dropped before, to bring a
    /// broker back where its clients look for it.
    pub async fn start_on(port: u16, upstream: String) -> Relay {
        // A relay dropped a moment ago closes its listener when its aborted task ends, at the
        // runtime's next turn: retry the port for a while.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let listener = loop {
            match TcpListener::bind(("127.0.0.1", port)).await {
                Ok(listener) => break listener,
                Err(e) if port == 0 || tokio::time::Instant::now() >= deadline => {
                    panic!("bind the relay: {e}")
                }
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(20)).await,
            }
        };
        let port = listener.local_addr().expect("the relay's address").port();
        let links = Arc::new(Mutex::new(Vec::new()));
        let held = links.clone();
        let accepted = AtomicUsize::new(0);
        let task = tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                if accepted.fetch_add(1, Ordering::SeqCst) + 1 >= RELAY_CAP {
                    // The listener is dropped: refused from now on.
                    return;
                }
                let upstream = upstream.clone();
                let link = tokio::spawn(async move {
                    if let Ok(mut server) = TcpStream::connect(&upstream).await {
                        let _ = server.set_nodelay(true);
                        let _ = client.set_nodelay(true);
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                    }
                });
                held.lock().unwrap().push(link);
            }
        });
        Relay { port, links, task }
    }

    /// Drop every open connection through the relay.
    pub fn cut(&self) {
        for link in self.links.lock().unwrap().drain(..) {
            link.abort();
        }
    }
}
