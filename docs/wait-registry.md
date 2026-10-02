# The wait registry

Every place mqtt_mdns waits on something else — a lock, a channel, the broker, a dependency's
`async fn` — carries a tag naming a row here:

```text
// WAIT: mqtt-pump-queue
let event = self.rx.recv().await;
```

The tag goes on its own line, directly above the statement: rustfmt moves a trailing comment
after an opening `{` into the block, where it no longer covers the wait.

The row says, once, why that wait cannot hang the proxy: **`acyclic`** (nothing it waits on can
wait back on any of its waiters) or **`bounded`** (it ends within a stated bound, and the row says
what happens on expiry). The rule and the tag format are Store's no-hang spec, §13.3 and §14
(`Store/docs/superpowers/specs/2026-09-30-no-hang-wait-graph-design.md`); the check is the
`wait-lint` crate, run by `tests/wait_registry.rs`.

It does not see a wait reached through a call to this crate's own `async fn`; the arguments are
checked by reading, and the waiters block below makes every new waiting function a reviewed diff.
Regenerate it after a change, from a checkout of tracing-init:

```text
cargo run --manifest-path wait-lint/Cargo.toml -- --root <mqtt_mdns> --src src --registry docs/wait-registry.md --write
```

## The rows

| Key | Kind | Waits on | Argument |
|---|---|---|---|
| `mqtt-request` | acyclic | rumqttc's request channel (`publish`, `publish_with_properties`, `subscribe`, `unsubscribe`, `disconnect`) | The channel drains only while its event loop is polled, and every connection's loop — the proxy's, the probe's, the cleanup's — is polled by a `Pump` (`Pump::start`), a task of its own that waits on nothing but the network: it forwards on an unbounded queue and never awaits a request or a bounded send. So a full channel (the broker withholding its acks, the in-flight window full) is back-pressure on the requester, never a cycle: it waits until the broker takes requests again, the pump reading its acks meanwhile. No requester is a task the pump waits on. (`an_expiring_sweep_against_a_stalled_broker_completes_once_it_recovers`, `a_cleanup_larger_than_its_channel_completes_once_the_broker_recovers`: both failed on the old code, whose pollers — the service's select loop, the cleanup's own task — awaited their own requests.) rumqttc's own stall — a packet-id collision left standing across a reconnect, after which it takes no request — is cleared by the pump that polls on after an error, the proxy's (`a_collision_standing_when_the_connection_drops_…`). A request is not lost to a dropped connection either: rumqttc's clean-up drains the channel, with the in-flight publishes, into a queue its next (clean-start) connection clears, and the proxy's pump keeps them for that connection — the last retained publish per topic, and every other request (`what_was_queued_when_the_connection_dropped_…`: on the old code all six were lost). |
| `mqtt-pump-queue` | acyclic | a pump's forward queue (`Incoming::recv`) | Unbounded (no-hang §14.6, ruling 1): the pump never waits on its owner, so the wait ends with the next message from the broker, or with the connection's end — `Disconnected` once the broker closes on a DISCONNECT, `Ended` when a maintenance connection fails, `None` if the pump stops. Unbounded on the network, so each owner that must end bounds it (`shutdown-flush`, `probe-window`, `probe-disconnect`, `cleanup-window`, `cleanup-bound`). A growing queue is a WARN once past 1000 (`mqtt_backlog_high`) and an INFO when it drains (`mqtt_backlog_drained`); when its owner drops it, the publishes left unread are counted in an INFO, which also closes a standing episode (`unread_publishes_at_the_connections_end_…`). |
| `mqtt-poll` | acyclic | the broker, over the network (`EventLoop::poll`) | The pump waits on nothing in this process, and nothing in it waits on the pump: the service's requests wait on the request channel (`mqtt-request`), and every owner that must end bounds its own waits. How long one poll takes is the network's, and only partly bounded. A connect ends within rumqttc's connection timeout (5 s). A connected broker that stops answering ends the poll with an error when the keep-alive ping after an unanswered one is due (5 s keep-alive: within about 10 s) — but only while writes go through: rumqttc 0.25's v5 event loop awaits its socket write and flush inside the poll with no timeout, so against a peer that stops reading, once the kernel's send buffer is full the poll waits until the kernel gives up on the connection — TCP's retransmission timeout, minutes (about 15 on Linux's defaults). On an error the proxy's pump logs the attempt (an INFO `mqtt_connection_error` at an outage's first failed attempt and DEBUG, counted, at the later ones; one WARN `external_failure` per outage, once it passes 30 s; an INFO `external_recovered` with `down_for_ms` and `attempts` when it reconnects: `an_outage_warns_once_…`, `a_short_broker_outage_…`. A broker that accepts each connection and drops it at once ends the outage at every CONNACK, so it never reaches the WARN: each drop is an outage's first attempt, an INFO, and each CONNACK its recovery, an INFO) and polls again a second later, which reconnects; a maintenance connection's pump hands its owner `Ended` and stops. |
| `mqtt-backlog-lock` | acyclic | the forward queue's high-water flag (`Backlog::raise`, `Backlog::lower`) | Held to read or set one timestamp and nothing else: the WARN and INFOs it decides are logged after it is released, since a log destination may block (tracing-init's file and console writers are synchronous). Nothing waits under it. (`the_backlog_logs_nothing_while_it_holds_its_lock`: it failed on the old code, which logged under the lock.) |
| `service-select` | acyclic | `Service::run`: the service's loop or the shutdown signal; `Service::work`: the pump's queue, the mDNS queue, the tick | None of them waits on the service's loop: the pump waits on the network (`mqtt-pump-queue`); a browse forwarder waits on the service only while the mDNS queue is full, never while the service waits on it (`mdns-forward`); the tick waits on time, and the signal on the OS (`shutdown-signal`). The shutdown preempts the loop at any await, so a handler held by back-pressure (`mqtt-request`) does not delay it. |
| `mdns-browse` | acyclic | mdns-sd's browse channel for one type, fed by the browser daemon's thread | The daemon's blocking send waits on the forwarder only while the channel is full, never while the forwarder waits on it. The service gives the daemon commands through mdns-sd's `try_send` (`send_cmd`), so it never waits on the daemon. Aborting the forwarder ends the wait. |
| `mdns-forward` | acyclic | the service's mDNS queue (256) | The send waits for the service's loop to take an event. The service never waits on a forwarder: it aborts them, and its calls into mdns-sd do not block. While it is held by back-pressure on the request channel it waits on the network (`mqtt-request`) — a chain, not a cycle. |
| `shutdown-flush` | bounded | the shutdown's flush (`Service::shutdown`) | Queue `Active=false` and a DISCONNECT, and wait until the broker closes the connection on the DISCONNECT, all within `SHUTDOWN_FLUSH` (2 s), the pump polling throughout. On expiry: a WARN (`active_flush_timeout`), and the shutdown goes on; the connection drops without a DISCONNECT, and the broker's last will publishes the same retained `Active=false`. (`shutdown_against_a_stalled_broker_ends_within_its_bound`: it failed on the old code, whose shutdown queued `Active=false` with nothing polling.) |
| `probe-window` | bounded | the duplicate-id probe's listen (`read_retained_active`) | `PROBE_WINDOW` (1.5 s) for a retained `Active` on the pump's queue. On expiry: no retained value, and the guard passes. |
| `probe-disconnect` | bounded | the probe's DISCONNECT | `PROBE_DISCONNECT` (500 ms) for the broker to close on it. On expiry: the probe returns anyway, and dropping its pump closes the connection (a probe has no last will and nothing to deliver). |
| `cleanup-window` | bounded | `--cleanup`'s listen for the retired id's retained entries | `CLEANUP_WINDOW` (2 s). On expiry: the collection is over and the clears begin. |
| `cleanup-bound` | bounded | `--cleanup` as a whole (`cleanup_within`) | `CLEANUP_BOUND` (30 s) for subscribing, collecting, clearing (back-pressure on `mqtt-request`) and the broker closing on the DISCONNECT behind the clears. On expiry: an error, and the process exits 1. (`a_cleanup_against_a_broker_that_never_recovers_fails_within_its_bound`.) |
| `shutdown-signal` | acyclic | the OS's SIGINT or SIGTERM (`shutdown_signal`: made in `main`, awaited in `Service::run`'s select) | Nothing in this process: tokio's signal handlers, installed on the select's first poll. Either signal ends `Service::run`'s select (`service-select`) and starts the bounded shutdown (`shutdown-flush`). SIGTERM is how systemd and launchd stop a service; unhandled, it ended the process on the spot, with no `Active=false` (`sigterm_starts_the_shutdown`: on the old code the signal killed the test process). A handler that cannot be installed is a WARN (`signal_handler_unavailable`), and that signal keeps its default. |
| `service-run` | acyclic | `Service::run` | `main` waits for the service; nothing waits on `main`, and the service's own waits are the rows above, its shutdown bounded (`shutdown-flush`). `main` then returns its exit code, never `process::exit`, so the log guard is dropped. |

## Settings

```wait-lint
# rumqttc's client calls, which wait on its request channel, and its event loop's `poll`, which
# waits on the network. Declared, they are waits even where this crate defines an async fn of the
# same name (the service's own `subscribe` helper, whose callers are tagged too).
wait-methods = publish, publish_with_properties, subscribe, unsubscribe, disconnect, poll
# Dependency calls whose .await waits on nothing in this process.
not-waits = sleep, sleep_until, yield_now
```

## Waiters (generated)

```wait-lint-waiters
cleanup-bound src/mqtt.rs cleanup_within
cleanup-window src/mqtt.rs clear_retired
mdns-browse src/service.rs Service::start_browse
mdns-forward src/service.rs Service::start_browse
mqtt-backlog-lock src/mqtt.rs Backlog::lower
mqtt-backlog-lock src/mqtt.rs Backlog::raise
mqtt-poll src/mqtt.rs Pump::start
mqtt-pump-queue src/mqtt.rs Incoming::recv
mqtt-pump-queue src/mqtt.rs disconnect_flushed
mqtt-request src/mqtt.rs clear_retired
mqtt-request src/mqtt.rs disconnect_flushed
mqtt-request src/mqtt.rs publish_traced
mqtt-request src/mqtt.rs read_retained_active
mqtt-request src/service.rs Service::acquire_gates
mqtt-request src/service.rs Service::on_connected
mqtt-request src/service.rs Service::on_tick
mqtt-request src/service.rs Service::release_gates
mqtt-request src/service.rs Service::subscribe
probe-disconnect src/mqtt.rs read_retained_active
probe-window src/mqtt.rs read_retained_active
service-run src/main.rs main
service-select src/service.rs Service::run
service-select src/service.rs Service::work
shutdown-flush src/service.rs Service::shutdown
shutdown-signal src/main.rs main
shutdown-signal src/main.rs shutdown_signal
```
