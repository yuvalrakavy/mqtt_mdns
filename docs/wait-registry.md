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
| `mqtt-request` | acyclic | rumqttc's request channel (`publish`, `publish_with_properties`, `subscribe`, `unsubscribe`, `disconnect`) | The channel drains only while its event loop is polled, and every connection's loop — the proxy's, the probe's, the cleanup's — is polled by a `Pump` (`Pump::start`), a task of its own that waits on nothing but the network: it forwards on an unbounded queue and never awaits a request or a bounded send. So a full channel (the broker withholding its acks, the in-flight window full) is back-pressure on the requester, never a cycle: it waits until the broker takes requests again, the pump reading its acks meanwhile. No requester is a task the pump waits on. (`an_expiring_sweep_against_a_stalled_broker_completes_once_it_recovers`, `a_cleanup_larger_than_its_channel_completes_once_the_broker_recovers`: both failed on the old code, whose pollers — the service's select loop, the cleanup's own task — awaited their own requests.) rumqttc's own stall — a packet-id collision left standing across a reconnect, after which it takes no request — is cleared by the pump that polls on after an error, the proxy's (`a_collision_standing_when_the_connection_drops_…`). A dropped connection loses what it had not delivered — rumqttc's clean-up drains the channel, with the in-flight publishes, into a queue its next (clean-start) connection clears — and nothing waits on it: the pump sends none of it again (rumqttc hands the in-flight publishes back in packet-id order, so a resent older value could land after the newer one: `a_newer_retained_value_in_flight_at_a_drop_…`, and a resent subscription grew with every flap: `a_subscription_queued_at_a_drop_…`; both failed on the old code, which replayed them), and names the lost retained topics in its next `Connected`; the service then republishes its whole catalog and a clear for each lost topic its catalog no longer holds (`what_a_dropped_connection_lost_…`, `a_lost_publish_gets_the_models_value_…`, `a_clear_lost_with_its_connection_…`, `a_broker_that_lost_its_retained_catalog_…`). |
| `mqtt-pump-queue` | acyclic | a pump's forward queue (`Incoming::recv`) | Unbounded (no-hang §14.6, ruling 1): the pump never waits on its owner, so the wait ends with the next message from the broker, or with the connection's end — `Disconnected` once the broker closes on a DISCONNECT, `Ended` when a maintenance connection fails, `None` if the pump stops. Unbounded on the network, so each owner that must end bounds it (`shutdown-flush`, `probe-window`, `probe-disconnect`, `cleanup-window`, `cleanup-bound`). A growing queue is a WARN once past 1000 (`mqtt_backlog_high`) and an INFO when it drains (`mqtt_backlog_drained`); when its owner drops it, the publishes left unread are counted in an INFO, which also closes a standing episode (`unread_publishes_at_the_connections_end_…`). |
| `mqtt-poll` | acyclic | the broker, over the network (`EventLoop::poll`) | The pump waits on nothing in this process, and nothing in it waits on the pump: the service's requests wait on the request channel (`mqtt-request`), and every owner that must end bounds its own waits. How long one poll takes is the network's, and only partly bounded. A connect ends within rumqttc's connection timeout (5 s). A connected broker that stops answering ends the poll with an error when the keep-alive ping after an unanswered one is due (5 s keep-alive: within about 10 s) — but only while writes go through: rumqttc 0.25's v5 event loop awaits its socket write and flush inside the poll with no timeout, so against a peer that stops reading, once the kernel's send buffer is full the poll waits until the kernel gives up on the connection — TCP's retransmission timeout, minutes (about 15 on Linux's defaults). On an error the proxy's pump logs the attempt (an INFO `connection_lost` at an outage's first failed attempt and DEBUG, counted, at the later ones; one WARN `external_failure` per outage, with `attempts` and `down_for_ms`, once it passes 30 s; an INFO `external_recovered` with both once a new connection proves alive — the broker's first PINGRESP on it, not its CONNACK, so a broker that accepts each connection and drops it is one outage that reaches its WARN: `an_outage_warns_once_…`, `a_short_broker_outage_…`, `a_broker_that_accepts_and_drops_each_connection_…`, which failed on the old code with 60 recoveries and no WARN) and polls again a second later, which reconnects; a maintenance connection's pump hands its owner `Ended` and stops. |
| `mqtt-backlog-lock` | acyclic | the forward queue's high-water flag (`Backlog::raise`, `Backlog::lower`) | Held to read or set one timestamp and nothing else: the WARN and INFOs it decides are logged after it is released, so that nothing a subscriber does — formatting, handing a line to a destination — runs under it (tracing-init's destinations no longer block the caller since 97eebba, but the lock does not rely on that). Nothing waits under it. (`the_backlog_logs_nothing_while_it_holds_its_lock`: it failed on the old code, which logged under the lock.) |
| `service-select` | acyclic | `Service::run`: the service's loop or the shutdown signal; `Service::work`: the pump's queue, the mDNS queue, the tick | None of them waits on the service's loop: the pump waits on the network (`mqtt-pump-queue`); a browse forwarder waits on the service only while the mDNS queue is full, never while the service waits on it (`mdns-forward`); the tick waits on time, and the stop signals on the OS (`stop-signal`). The shutdown preempts the loop at any await, so a handler held by back-pressure (`mqtt-request`) does not delay it. |
| `mdns-browse` | acyclic | mdns-sd's browse channel for one type, fed by the browser daemon's thread | The daemon's blocking send waits on the forwarder only while the channel is full, never while the forwarder waits on it. The service gives the daemon commands through mdns-sd's `try_send` (`send_cmd`), so it never waits on the daemon. Aborting the forwarder ends the wait. |
| `mdns-forward` | acyclic | the service's mDNS queue (256) | The send waits for the service's loop to take an event. The service never waits on a forwarder: it aborts them, and its calls into mdns-sd do not block. While it is held by back-pressure on the request channel it waits on the network (`mqtt-request`) — a chain, not a cycle. |
| `shutdown-flush` | bounded | the shutdown's flush (`Service::shutdown`) | Queue `Active=false` and a DISCONNECT, and wait until the broker closes the connection on the DISCONNECT, all within `SHUTDOWN_FLUSH` (2 s), the pump polling throughout. On expiry: an INFO (`bridge_shutdown_cut`, with `bound_ms`: what holds the flush is the broker, whose outage is logged already), and the shutdown goes on; the connection drops without a DISCONNECT, and the broker's last will publishes the same retained `Active=false`. (`shutdown_against_a_stalled_broker_ends_within_its_bound`: it failed on the old code, whose shutdown queued `Active=false` with nothing polling.) |
| `probe-window` | bounded | the duplicate-id probe's listen (`read_retained_active`) | `PROBE_WINDOW` (1.5 s) for a retained `Active` on the pump's queue. On expiry: no retained value, and the guard passes. |
| `probe-disconnect` | bounded | the probe's DISCONNECT | `PROBE_DISCONNECT` (500 ms) for the broker to close on it. On expiry: the probe returns anyway, and dropping its pump closes the connection (a probe has no last will and nothing to deliver). |
| `cleanup-window` | bounded | `--cleanup`'s listen for the retired id's retained entries | `CLEANUP_WINDOW` (2 s). On expiry: the collection is over and the clears begin. |
| `cleanup-bound` | bounded | `--cleanup` as a whole (`cleanup_within`) | `CLEANUP_BOUND` (30 s) for subscribing, collecting, clearing (back-pressure on `mqtt-request`) and the broker closing on the DISCONNECT behind the clears. On expiry: an error, and the process exits 1. (`a_cleanup_against_a_broker_that_never_recovers_fails_within_its_bound`.) |
| `stop-signal` | acyclic | the OS's SIGINT or SIGTERM (`StopSignals::requested`) | Nothing in this process: tokio's signal handlers, both installed by `StopSignals::register` as the first thing `main` does after building the runtime — before the logging configuration is read, the arguments acted on or anything started — so a signal is never lost and never ends the process on the spot. `requested` is cancel-safe: each startup phase races it (`logging-start`, `startup-stop`) and the service's run ends on it (`service-select`), starting the bounded shutdown (`shutdown-flush`). (`sigint_and_sigterm_start_the_stop_from_their_registration`; `a_stop_while_the_startup_is_stuck_in_the_filesystem_…`: on the old code SIGTERM killed the process.) A handler that cannot be installed is a WARN once the logging runs (`signal_handler_unavailable`), and that signal keeps its default. |
| `logging-start` | bounded | the logging's start on a blocking thread (`start_within(start_logging, ..)`: tracing-init finds and reads `logging.toml`, opens the file log and resolves the GELF host), or a stop signal | The thread waits on the filesystem and on a name lookup, which can stall (a hung mount, a resolver that does not answer); the select waits on that thread, within `LOGGING_START` (15 s), or on the OS (`stop-signal`), and nothing in the process waits back. tracing-init bounds the destinations' starts itself (5 s each, then the destination is skipped: `a_log_file_stuck_in_the_filesystem_does_not_stop_the_proxy`), so `LOGGING_START`, past their sum, is for what it does not bound: finding and reading `logging.toml` on a stalled mount (`a_logging_start_stuck_in_a_synchronous_call_…`, in-process; a FIFO is not a file to tracing-init, so the process test stands that read in with a debug-build hook, `MQTT_MDNS_TEST_LOGGING_GATE`, which makes the start read a FIFO the test holds). A stop wins over a stalled start: `proxy` returns (`a_stop_while_the_startup_is_stuck_in_the_filesystem_…`: on the old code SIGTERM killed the process). On expiry: logging never stops the proxy, so it goes on without a log (a line on stderr); should the thread finish later, its subscriber starts then and its guard is dropped, stopping the OpenTelemetry export. Either way a thread stuck there is left to the runtime's bounded end (`runtime-shutdown`). |
| `startup-stop` | acyclic | a startup phase — `--cleanup` (`cleanup-bound`) or the duplicate-id guard (`probe-window`, `probe-disconnect`) — or a stop signal | Each phase's own waits are bounded rows; the stop (`stop-signal`) preempts it, dropping its pump. |
| `service-run` | acyclic | `Service::run` | `run` waits for the service; nothing waits on `run`, and the service's own waits are the rows above, its shutdown bounded (`shutdown-flush`). |
| `stderr-note` | bounded | a note's write to stderr, on a thread of its own (`note`) | `NOTE_BOUND` (250 ms) for the write to go out. A stderr nobody drains (a supervisor's pipe that has stopped) holds the writing thread, never its caller: the proxy's start, its refusal to start, its stop. On expiry: the caller goes on, the thread is left behind (the process's exit ends it), and the note may be lost — everything it says is also logged through tracing when the logging runs. (`a_startup_whose_output_has_stopped_draining_still_ends`, `a_stop_while_the_logging_starts_does_not_wait_on_a_stalled_output`: both failed on the old code, which printed to that output and waited for good.) |
| `proxy-run` | acyclic | `main`'s `block_on(proxy(..))` | `main` waits for the proxy on its own thread; nothing waits on `main`. The proxy's waits are the rows above. `main` then ends the runtime (`runtime-shutdown`), drops the log guard (tracing-init bounds its flush and its OpenTelemetry shutdown, about 4 s in all) and returns its exit code, never `process::exit`. |
| `runtime-shutdown` | bounded | the runtime's end (`Runtime::shutdown_timeout`): its worker threads and its blocking threads | `RUNTIME_SHUTDOWN` (1 s). Dropping a runtime instead would wait without limit for a thread still in a synchronous call — a broker host name being resolved (tokio resolves on a blocking thread, which rumqttc's connect timeout abandons but cannot end), the logging's start on a stalled mount. On expiry: such threads are left behind, a WARN (`shutdown_timeout`), and the process exits, which ends them. (`a_stop_while_the_startup_is_stuck_in_the_filesystem_…`, its logging's start held in a read that never returns by itself: its control drops the runtime instead, and the proxy never ends.) |

## Settings

```wait-lint
# rumqttc's client calls, which wait on its request channel, and its event loop's `poll`, which
# waits on the network. Declared, they are waits even where this crate defines an async fn of the
# same name (the service's own `subscribe` helper, whose callers are tagged too).
wait-methods = publish, publish_with_properties, subscribe, unsubscribe, disconnect, poll
# Dependency calls whose .await waits on nothing in this process.
not-waits = sleep, sleep_until, yield_now
# Tokio's synchronous end of a runtime, which waits on its threads.
blocking-methods = shutdown_timeout
# This crate's own async methods awaited on a receiver other than `self`, and no dependency's.
local-methods = requested
```

## Waiters (generated)

```wait-lint-waiters
cleanup-bound src/mqtt.rs cleanup_within
cleanup-window src/mqtt.rs clear_retired
logging-start src/main.rs start_within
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
proxy-run src/main.rs main
runtime-shutdown src/main.rs end_runtime
service-run src/main.rs run
service-select src/service.rs Service::run
service-select src/service.rs Service::work
shutdown-flush src/service.rs Service::shutdown
startup-stop src/main.rs run
stderr-note src/main.rs note
stop-signal src/main.rs StopSignals::requested
stop-signal src/main.rs proxy
```
