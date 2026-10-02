# mqtt_mdns — mDNS proxy fabric over MQTT

Cross-subnet mDNS (DNS-SD / Bonjour / zeroconf) browse and publish, carried over MQTT.

mDNS multicast does not cross subnets. `mqtt_mdns` runs one proxy per subnet; all proxies share
one MQTT broker and together form a **realm** — a single mDNS-visibility space stitched across
subnets. Clients never touch mDNS: they declare *intents* over MQTT (browse interests, publish
requests) and read a retained *catalog* of discovered services. A publisher and a consumer on the
same subnet is just the private case of the general cross-subnet design.

```text
 subnet A                      MQTT broker                      subnet B
┌───────────────┐      ┌───────────────────────┐      ┌───────────────┐
│ mqtt_mdns (pa)│ ⇄    │ {realm}/Interest/...  │    ⇄ │ mqtt_mdns (pb)│
│  mDNS ⇄ MQTT  │      │ {realm}/Publish/...   │      │  mDNS ⇄ MQTT  │
└──────┬────────┘      │ {realm}/Service/...   │      └──────┬────────┘
       ▼               │ {realm}/Active/...    │             ▼
  AirPlay speakers,    └──────────┬────────────┘        printers, TVs,
  printers, ...                   ⇄                     HomeTouch panels...
                          any MQTT client
                  (browse the catalog / publish services)
```

## The topic contract

`{realm}` is the configurable topic root (default `Mdns`) — multiple realms coexist on one
broker without interference. *Intents are realm-wide and belong to no proxy; only observations
carry a proxy origin.*

| Topic | Who writes | Payload |
|---|---|---|
| `{realm}/Active/{proxy}` | proxy | `"true"`/`"false"` — liveness (retained, MQTT last-will). Gate your reads of a proxy's `Service/` entries on it |
| `{realm}/Interest/{type}/{consumer}` | client | retained JSON `{}` — proxies browse the union of interests per type; clear (zero-length retained) to withdraw |
| `{realm}/Publish/{type}/{instance}` | client | retained JSON request (below) — **one request, realm-wide**: every proxy advertises it on its own subnet |
| `{realm}/Service/{type}/{instance}/{proxy}` | proxy | retained JSON `{name, host, port, addrs[], txt}` — a discovered instance as seen by `{proxy}`; removal = retained clear |
| `{realm}/Event/{type}/{instance}/{proxy}` | proxy | non-retained removal event `{reason: "removed"\|"swept"\|"withdrawn"}` |

- `{type}` is the bare DNS-SD form (`_raop._tcp` — no domain, no trailing dot).
- `{instance}` topic segments are percent-encoded derived keys; the **payload `name` is the
  authoritative raw instance name** (mDNS names may contain `/`, `+`, `#`, anything).
- All topics QoS 1. Zero-length payload on a retained intent topic means removal.

### Browsing (e.g. find all AirPlay speakers, all subnets)

```text
publish retained:  Mdns/Interest/_raop._tcp/my-client   ←  {}
subscribe:         Mdns/Service/_raop._tcp/#
```

The retained catalog arrives immediately on subscribe; updates and removals follow live. Without
at least one interest in a type, that type's catalog is empty by design — the catalog reflects
active browsing.

### Publishing a service

```json
// retained → Mdns/Publish/_myservice._tcp/My%20Service
{
  "name": "My Service",
  "port": 2000,
  "addrs": ["10.0.2.7"],
  "txt": {"version": "1"},
  "gates": [{"topic": "MySystem/Active/me", "value": "true"}]
}
```

Addresses are always explicit (MQTT has no source address to infer from). Every proxy in the
realm registers the service on its subnet — proxy registration for a foreign address is the
normal case.

**Gates** control the advertisement lifetime. Each gate is a `(topic, value)` pair, evaluated
non-latching: ON iff the last message seen on the topic equals the value, and ON while the topic
has delivered nothing. The service is advertised while **at least one** gate is ON; zero gates =
durable. The canonical pattern: point a gate at your own MQTT last-will topic — your service is
withdrawn (mDNS goodbye on every subnet) when you die, and re-advertised when your birth message
returns, with no re-request. Gate topics are absolute broker topics, deliberately not
realm-relative, so an intermediary can register a service gated on the *target's* liveness and
exit. Retained gate topics are the supported agreement pattern (all proxies evaluate them
identically); non-retained gates are per-proxy best-effort.

## Proxy identity

- Default proxy id = the served interface's IPv4 subnet, topic-encoded: `10.0.2.0-24`
  (self-documenting origin labels). `--proxy-id` overrides — recommended for production.
- MQTT client id = `{realm}-{proxy}` (client ids are broker-scoped; realms may share a broker).
- One proxy per subnet (two would fight mDNS name-conflict resolution over the same
  registrations). A duplicate-id start is refused via a probe-connection check of the retained
  `Active` value.
- Renaming/renumbering orphans the old id's retained entries — clean up with
  `--cleanup <old-id>`.

## Running

```text
mqtt_mdns <broker[:port]> [options]

--realm <name>       realm name (topic root + client-id prefix), default Mdns
--proxy-id <id>      proxy id, default: served interface's IPv4 subnet
--interface <name>   interface to serve; auto-selected only when exactly one
                     IPv4 candidate exists (refuses with a list otherwise)
--cleanup <old-id>   clear a retired proxy id's retained entries, then exit
```

Examples:

```sh
mqtt_mdns localhost                      # zero-config single-NIC host
mqtt_mdns 10.0.1.5 --proxy-id tlv        # production deployment
mqtt_mdns 10.0.1.5 --cleanup 10.0.3.0-24 # retire an old id
```

What the proxy says about its life — its logging's summary, its version, a stop, a refusal to
start — goes through tracing, whose destinations drop lines rather than wait. Only what tracing
cannot carry (the logging is not running) or a person at a terminal must see (a start refused) is
also noted on stderr, from a thread the proxy waits on for 250 ms at most, so an output nobody
drains (a supervisor's pipe that has stopped) never holds its start or its stop. The interactive
command line's own output is the exception: rustop's usage and argument errors (`--help`, a bad
option), and `--cleanup`'s result.

SIGINT (Ctrl-C) or SIGTERM (how systemd and launchd stop a service) shuts the proxy down
gracefully: mDNS goodbyes, `Active=false`, and the DISCONNECT, within 2 s. Both are handled from
the first thing the proxy does, before it reads any configuration: a stop during the startup (the
logging starting, `--cleanup`, the duplicate-id guard) ends it at once. The process's end is
bounded too: a thread still in a synchronous call — a broker host name being resolved, the
logging's start on a stalled mount — is left behind after 1 s (`shutdown_timeout`, a WARN), not
waited for.

Logging and tracing follow the fleet policy (Store's `docs/guides/logging-policy.md`): a file log
in `logs/` under the working directory, plus GELF and OTLP to logmon as `logging.toml` says.
`tracing-init` finds `logging.toml` by searching upward from the process's **working directory**
(not the binary's directory), or takes the path in `LOG_CONFIG`. This repo ships no service unit,
so whatever starts the proxy must set its working directory to (or below) the directory holding
`logging.toml` — launchd's `WorkingDirectory`, systemd's `WorkingDirectory=` — or set
`LOG_CONFIG`. Logging never stops the proxy: a destination that cannot start (an unwritable
`logs/`, an unresolvable log host), or has not started within 5 s (its file or its log host stuck),
is skipped whatever `logging.toml` says — tracing-init's own bound — and if logging cannot start
at all, or has not started within 15 s (`logging.toml` itself on a stalled mount, which
tracing-init reads without a bound), the proxy runs without it (a line on stderr says so). Once
running, the console, file and GELF destinations never block the proxy: tracing-init writes them
through lossy buffers, and a destination that stalls costs lines (a WARN `log_lines_dropped`),
not threads. Outgoing publishes carry a W3C `traceparent` MQTT v5
user-property when a trace is active.

## Building and testing

```sh
cargo build --release
cargo test --bin mqtt_mdns       # unit and saturation tests: an in-process fake broker on
                                 # 127.0.0.1 (for mDNS, see below)
cargo test --test wait_registry  # every wait tagged against docs/wait-registry.md
cargo test --test startup        # the binary as a process: logging never stops it, and a stop
                                 # ends a startup stuck in the filesystem
cargo test --test fabric   # integration: needs an MQTT broker at localhost:1883
                           # and real mDNS (multicast) on a local interface
```

(A bare `cargo test` runs the fabric suite too.) The saturation tests hold the fake broker's acks
so rumqttc's request channel fills, and check that the proxy, its shutdown and `--cleanup` still
finish (Store's no-hang spec, §14). Every wait carries a `// WAIT: <row>` tag, on its own line
above the statement, naming a row of `docs/wait-registry.md`; `docs/no-hang-3b-controls.toml`
holds the negative controls.

The unit tests' services start real `mdns-sd` daemons, and those are **not** loopback-only:
`mdns-sd` binds the wildcard address and joins the mDNS multicast group on every interface as
each daemon starts, and only then takes the `disable_interface` that leaves it loopback. The tests
put the daemons on an OS-assigned port rather than 5353, so no mDNS datagram — the LAN's, or this
host's own responders' — is addressed to them; and they register and browse nothing, so they send
none. `tests/startup.rs` exits before any MQTT or mDNS.

The integration suite spawns real proxy processes, a real mDNS peer (a second `mdns-sd`
instance), and exercises the full contract: liveness LWT, interest→catalog round-trips, publish
gating and recovery, request updates, interest withdrawal, restart sweep, duplicate-id guard,
`--cleanup`, two-proxy fabrics, and topic-hostile instance names. Each test runs in its own
throwaway realm, so a shared broker is safe.

## Design notes

- Registrar and browser are separate `mdns-sd` daemons, so fabric-published services are
  discovered back into the catalog through real mDNS like any native hardware.
- Re-registering a fullname immediately after unregistering it makes RFC 6762 probing race the
  proxy's own goodbye (the service gets renamed `Name (2)`) — registrations within 2 s of an
  unregister are deferred briefly.
- Each MQTT connection's event loop is polled by a pump, a task that waits on nothing else and
  forwards what arrives on an unbounded queue (a WARN past 1000 unread). rumqttc's request
  channel drains only while the loop is polled, so a full channel is back-pressure on the
  service, never a wait on itself.
- A broker outage is one episode in the log: an INFO (`connection_lost`) at its first failed
  attempt (the later ones are DEBUG, counted), one WARN (`external_failure`, with `attempts` and
  `down_for_ms`) once it has lasted 30 s, and an INFO (`external_recovered`, with both) once a new
  connection proves alive — the broker's first answer to a keep-alive on it, not its CONNACK. A
  broker that accepts each connection and drops it (a client id another client keeps taking over,
  a broker restarting in a loop) is one outage that reaches its WARN.
- Every CONNACK, the proxy subscribes (to `Service/#` too while its startup sweep's window is
  open), then announces `Active=true`, then republishes its whole
  retained catalog from its own state: a broker restarted without persistence lost it, and a
  dropped connection lost whatever it had in flight or queued (rumqttc 0.25's next connection is
  a clean start, which drops it). The pump sends none of that again — rumqttc hands the in-flight
  publishes back in packet-id order, so a resent older value could land after the newer one — but
  names the retained topics the drop lost, and the proxy sends each its current value: the entry,
  or the clear of a removal whose clear went down with the connection.
- A proxy's graceful shutdown publishes `Active=false` and disconnects, waiting until the broker
  closes on the DISCONNECT (so it has taken `Active=false`), all within 2 s; it leaves its
  retained catalog in place: a proxy bounce must not make every service "disappear" realm-wide.
  Consumers gate on `Active`; the startup sweep reconciles stale entries.

Known limits, not done here:

- A removal event (the non-retained `Event/` publish) queued when a connection drops is lost with
  it; the retained clear it accompanies is not.
- A broker restored from an older persistence snapshot can bring back an entry the proxy has
  cleared since; only the startup sweep reconciles that, at the proxy's next start.

This replaces the original Go `mdnsProxy` (TCP/XML protocol). Full design history and contract
rationale: `docs/superpowers/specs/2026-06-12-mqtt-mdns-bridge-design.md` in the Store repo.
