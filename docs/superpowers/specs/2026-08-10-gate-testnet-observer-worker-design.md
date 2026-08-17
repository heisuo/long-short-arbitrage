# Gate TestNet Observer Worker Design

**Status:** Approved in conversation on 2026-08-10

## 1. Goal and release boundary

This sub-project turns the existing durable execution domain into a long-running,
single-owner Gate TestNet observer. It proves the process lifecycle, worker lease,
authenticated/public WebSocket subscriptions, restart/reconnect recovery, stale-data
handling, health reporting, and PushPlus alerts before autonomous order management is
enabled.

This release has no autonomous order authority. It must not create, cancel, amend, or
trigger any Gate order. Existing explicit TestNet smoke commands remain separate and
are not imported or called by the worker.

## 2. Alternatives considered

1. **Observer-first worker (selected).** Build and operate every failure boundary while
   allowing only REST GET and WebSocket subscribe/unsubscribe/ping traffic.
2. REST polling worker. Simpler transport, but higher latency and request volume, and
   it does not validate the streaming design needed by replenishment and take-profit.
3. Full write-enabled worker. Shorter path to trading, but combines stream, recovery,
   ownership, and order-management risk in one deployment.

## 3. Process architecture

The deployment contains three processes sharing the same SQLite database and encrypted
credential rows:

- `api`: existing FastAPI control and PushPlus outbox dispatcher.
- `web`: existing browser application.
- `worker`: a separate Python entry point, disabled by default and hard-locked to
  TestNet observation.

The worker acquires the existing `worker_leases` row named `execution-observer` with a
10-second TTL and renews it every 3 seconds. It exits its active loop immediately if
renewal fails. A second process that cannot acquire the lease remains idle and retries
with bounded backoff; it never opens Gate connections while it is not the owner.

## 4. Persisted runtime health

A new singleton `worker_runtime_status` table records low-frequency operational state:

- logical name and current holder ID;
- phase: `stopped`, `starting`, `reconciling`, `observing`, `paused`, or `error`;
- fixed environment `testnet` and explicit `observer_only=true` guard;
- last heartbeat, last WebSocket message, and last successful REST recovery time;
- consecutive REST failures, active run count, active contract count;
- bounded stable error code and optimistic version.

The worker updates this row at most once per second or on a phase change. Market ticks,
order events, positions, balances, and raw exchange payloads are never written to this
table. The API exposes a redacted read-only status endpoint; it never returns a holder
ID, user ID, API key, signature, secret, or raw Gate error body.

## 5. Run discovery and credential handling

The worker only observes durable runs whose desired state is `running`, whose lifecycle
is active (`starting`, `running`, `reconciling`, or `paused`), and whose connection is a
verified TestNet trading connection. Live rows, read-only connections, invalid contract
allowlists, or identity mismatches are rejected before any WebSocket connection.

API credentials are decrypted locally for one account session and never logged. The
raw Gate user ID is obtained at startup through the signed account-detail REST read,
hashed with the existing account-identity function, and compared with the stored hash.
The raw ID remains only in process memory because private Gate WebSocket channel
payloads require it.

## 6. Read-only reconciliation gate

Before streaming starts, and after every reconnect, the worker enters `reconciling` and
performs bounded signed REST GET snapshots for each active account/contract. It reads
account mode, positions, ordinary orders, price-triggered orders, and known fills using
the existing validated Gate response parsers and recovery bounds.

The observer does not mutate strategy runs, side-cycle trackers, virtual batches,
managed orders, intents, or fills. It records only runtime health. If the snapshot is
malformed, truncated, belongs to another account, or cannot be completed after three
consecutive cycles, the worker enters `paused` and emits a durable notification.

This observer release treats the REST snapshot as the restart source of truth but does
not claim that local/exchange discrepancies have been repaired. Enabling order writes
will require a later reconciliation plan that proves exact local state transitions.

## 7. WebSocket protocol and in-memory state

The only production endpoint is the fixed official Gate USDT futures TestNet URL:
`wss://ws-testnet.gate.com/v4/ws/futures/usdt`. It is not configurable from an
environment variable.

Connections send `X-Gate-Size-Decimal: 1` and subscribe to:

- public: `futures.trades`, `futures.tickers` for every active contract;
- private per account/contract: `futures.orders`, `futures.usertrades`,
  `futures.positions`, `futures.autoorders`;
- private per account: `futures.balances`.

Private subscriptions use HMAC-SHA512 over
`channel=<channel>&event=subscribe&time=<unix-seconds>`. The signing function returns a
request object but no logs or exceptions may contain the key, signature, secret, or raw
user ID.

The decoder accepts at most 1 MiB per JSON message, rejects duplicate keys, excessive
nesting/items/strings, unknown response shapes, invalid contracts, non-canonical IDs,
non-finite numbers, and timestamps outside bounded lexical forms. Subscription errors
are fatal to that session.

The snapshot store is bounded to active contracts and keeps only the latest validated
trade price/time, mark price/time, and last private event metadata per channel. Older or
duplicate public events cannot move the stored timestamp backward. Private messages
are diagnostic in this release and are not applied to execution state.

## 8. Liveness, reconnect, and error rules

The WebSocket implementation relies on protocol ping/pong and also sends Gate's
application `futures.ping` every 10 seconds. No valid message for 5 seconds marks the
stream stale, changes runtime phase to `paused`, and prevents observation from being
reported healthy.

Reconnect delays are bounded exponential steps of 1, 2, 5, 10, and 30 seconds. Each
new socket must repeat REST recovery and receive successful subscription responses
before returning to `observing`.

Stable notification events cover lease loss, stream stale/disconnected, stream
recovered, three REST recovery failures, identity mismatch, malformed exchange data,
and worker recovered. They use the existing durable PushPlus outbox; notification
network failures never change worker state.

## 9. Capability isolation

The observer entry point depends on narrow protocols for lease/status persistence,
REST snapshot reads, and WebSocket subscriptions. It must not import ordinary-order or
price-order coordinators. Tests inject transports and assert that REST methods are GET
only and WebSocket channels cannot be order-place/order-cancel/account-trade channels.

Configuration defaults are fail-closed:

- `EXECUTION_WORKER_ENABLED=false`;
- environment fixed to `testnet`;
- observer mode fixed to true in this release;
- invalid TTL, renewal, stale, timeout, or reconnect settings fail process startup.

## 10. Verification and acceptance

Acceptance requires:

- migrations from an empty database and every supported prior revision;
- lease contention, takeover after expiry, renewal, release, and lease-loss tests;
- deterministic WebSocket fixture tests for all subscribed channels, malformed inputs,
  signing, subscription acknowledgement, ping, stale detection, reconnect, and ordering;
- startup/reconnect tests proving REST recovery precedes streaming and no state-changing
  repository or Gate method is called;
- API and frontend tests for redacted worker health;
- PushPlus exact-once/deduplicated state transition tests;
- full backend/frontend suites, Docker Compose validation, source compilation, diff
  checks, and secret scans;
- no real Gate or PushPlus network request during automated tests.

Live trading and autonomous TestNet order management remain explicitly out of scope.
