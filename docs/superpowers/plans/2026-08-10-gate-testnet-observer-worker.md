# Gate TestNet Observer Worker Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a single-owner, TestNet-only Gate observer worker with restart recovery, authenticated/public WebSocket subscriptions, redacted health reporting, and PushPlus fault notifications, without any autonomous order authority.

**Architecture:** A separate Python worker process shares the existing SQLite database, owns the existing durable worker lease, performs bounded read-only REST recovery, and then consumes Gate JSON WebSocket channels into a bounded in-memory snapshot. A small runtime-health table and read-only API/UI expose low-frequency state; the worker cannot import or invoke order coordinators.

**Tech Stack:** Python 3.12, asyncio, websockets, SQLAlchemy 2, Alembic, FastAPI, React 19, TypeScript, pytest, Vitest, Docker Compose.

---

### Task 1: Runtime health persistence

**Files:**
- Modify: `backend/app/models.py`
- Create: `backend/alembic/versions/20260810_10_worker_runtime_status.py`
- Modify: `backend/app/core/schema_compat.py`
- Create: `backend/app/services/worker_runtime.py`
- Modify: `backend/tests/test_execution_migrations.py`
- Create: `backend/tests/test_worker_runtime.py`

- [x] **Step 1: Write failing model, migration, and repository tests**

Test an empty migration and upgrade from `20260809_09`; require one canonical
`execution-observer` row, TestNet/observer guards, valid phases, UTC timestamps,
nonnegative counters, bounded error codes, versioning, redacted DTO output, and atomic
phase/heartbeat updates.

- [x] **Step 2: Run RED**

Run: `pytest -q backend/tests/test_worker_runtime.py backend/tests/test_execution_migrations.py`

Expected: FAIL because `WorkerRuntimeStatus` and revision `20260810_10` do not exist.

- [x] **Step 3: Implement the minimal schema and repository**

Add `WorkerRuntimeStatus`, the Alembic revision and immutable schema validator. Implement
`WorkerRuntimeRepository.ensure_row`, `claim_holder`, `heartbeat`, `transition`, and
`public_status`; reject unbounded strings, naive datetimes, holder mismatches, invalid
transitions, live environment, or `observer_only=False`.

The public contract used by later tasks is:

```python
WorkerPhase = Literal["stopped", "starting", "reconciling", "observing", "paused", "error"]

@dataclass(frozen=True, slots=True)
class WorkerPublicStatus:
    enabled: bool
    phase: WorkerPhase
    online: bool
    environment: Literal["testnet"]
    observer_only: Literal[True]
    active_runs: int
    active_contracts: int
    consecutive_rest_failures: int
    last_heartbeat_at: datetime | None
    last_ws_message_at: datetime | None
    last_rest_success_at: datetime | None
    last_error_code: str | None

class WorkerRuntimeRepository:
    def claim_holder(self, holder_id: str) -> None: ...
    def heartbeat(self, holder_id: str, *, last_ws_message_at: datetime | None = None) -> None: ...
    def transition(self, holder_id: str, phase: WorkerPhase, *, active_runs: int = 0,
                   active_contracts: int = 0, rest_failures: int = 0,
                   last_rest_success_at: datetime | None = None,
                   error_code: str | None = None) -> None: ...
    def public_status(self, *, enabled: bool, stale_after_seconds: int = 10) -> WorkerPublicStatus: ...
```

- [x] **Step 4: Run GREEN**

Run: `pytest -q backend/tests/test_worker_runtime.py backend/tests/test_execution_migrations.py`

- [x] **Step 5: Commit**

Run: `git add backend/app backend/alembic/versions backend/tests && git commit -m "Persist observer worker runtime health"`

### Task 2: Gate WebSocket message boundary

**Files:**
- Modify: `backend/pyproject.toml`
- Create: `backend/app/services/gate_stream_protocol.py`
- Create: `backend/tests/test_gate_stream_protocol.py`

- [x] **Step 1: Write failing protocol tests**

Use official-shaped fixtures to test public/private subscription frames, exact
HMAC-SHA512 signing, no auth on public channels, decimal header requirement, successful
acknowledgements, Gate errors, `futures.pong`, trades, tickers, orders, user trades,
positions, autoorders, and balances. Reject duplicate JSON keys, messages over 1 MiB,
deep/large payloads, invalid IDs/contracts/decimals/timestamps, binary frames, and every
account-trade/order-place/cancel channel.

- [x] **Step 2: Run RED**

Run: `pytest -q backend/tests/test_gate_stream_protocol.py`

Expected: FAIL because `gate_stream_protocol` does not exist.

- [x] **Step 3: Implement the minimal pure protocol module**

Add immutable message DTOs, `build_subscription`, `build_ping`, `decode_gate_message`,
and `MarketSnapshotStore`. Keep one latest record per active contract/channel, ignore
older/duplicate public data, and never retain auth material or raw payloads.

```python
AllowedChannel = Literal[
    "futures.trades", "futures.tickers", "futures.orders",
    "futures.usertrades", "futures.positions", "futures.autoorders",
    "futures.balances",
]

@dataclass(frozen=True, slots=True)
class GateStreamEvent:
    channel: AllowedChannel | Literal["futures.pong"]
    event: Literal["subscribe", "update", "all"]
    occurred_at: datetime
    contract: str | None
    price: Decimal | None
    mark_price: Decimal | None

def build_subscription(channel: AllowedChannel, payload: tuple[str, ...], *,
                       now_seconds: int, api_key: str | None = None,
                       api_secret: str | None = None) -> str: ...
def build_ping(*, now_seconds: int) -> str: ...
def decode_gate_message(raw: str | bytes) -> tuple[GateStreamEvent, ...]: ...

class MarketSnapshotStore:
    def __init__(self, active_contracts: frozenset[str]) -> None: ...
    def apply(self, event: GateStreamEvent) -> bool: ...
```

- [x] **Step 4: Run GREEN**

Run: `pytest -q backend/tests/test_gate_stream_protocol.py`

- [x] **Step 5: Commit**

Run: `git add backend/pyproject.toml backend/app/services/gate_stream_protocol.py backend/tests/test_gate_stream_protocol.py && git commit -m "Validate Gate observer stream messages"`

### Task 3: Reconnecting TestNet stream client

**Files:**
- Create: `backend/app/services/gate_stream_client.py`
- Create: `backend/tests/test_gate_stream_client.py`

- [x] **Step 1: Write failing async client tests**

Inject a fake connector/socket and clocks. Prove the fixed TestNet URL and decimal
header, public/private subscriptions, acknowledgement timeout, application ping,
protocol pong compatibility, 5-second stale failure, bounded reconnect schedule,
subscription error handling, cancellation-safe close, and that secrets do not appear in
exceptions or captured logs.

- [x] **Step 2: Run RED**

Run: `pytest -q backend/tests/test_gate_stream_client.py`

Expected: FAIL because `GateStreamClient` does not exist.

- [x] **Step 3: Implement the minimal stream session**

Implement a single-session `GateStreamClient.observe` that connects only to the fixed
TestNet origin, subscribes allowed channels, waits for every acknowledgement, updates
the bounded snapshot store, sends `futures.ping`, invokes safe state callbacks, and
raises stable local error codes on stale/disconnect/protocol failure. Reconnect policy
remains in the worker orchestrator.

```python
TESTNET_WS_URL = "wss://ws-testnet.gate.com/v4/ws/futures/usdt"

class GateStreamClient:
    async def observe(
        self,
        *,
        user_id: str,
        api_key: str,
        api_secret: str,
        contracts: tuple[str, ...],
        store: MarketSnapshotStore,
        on_message: Callable[[datetime], None],
        stop: asyncio.Event,
    ) -> None: ...
```

- [x] **Step 4: Run GREEN**

Run: `pytest -q backend/tests/test_gate_stream_client.py backend/tests/test_gate_stream_protocol.py`

- [x] **Step 5: Commit**

Run: `git add backend/app/services/gate_stream_client.py backend/tests/test_gate_stream_client.py && git commit -m "Add Gate TestNet observer stream client"`

### Task 4: Read-only discovery, identity, and recovery

**Files:**
- Create: `backend/app/services/observer_recovery.py`
- Create: `backend/tests/test_observer_recovery.py`

- [x] **Step 1: Write failing recovery tests**

Seed active/inactive TestNet and live runs. Verify only active verified TestNet trading
runs are selected; allowed contracts are enforced; secrets are decrypted only after
selection; account detail supplies an in-memory user ID whose hash matches the stored
identity; each account/contract receives a bounded existing Gate recovery snapshot;
and no strategy/execution row changes. Assert the injected REST transport receives GET
only. Cover live rows, hash mismatch, truncated snapshot, malformed credentials, three
failures, and secret-safe errors.

- [x] **Step 2: Run RED**

Run: `pytest -q backend/tests/test_observer_recovery.py`

Expected: FAIL because `ObserverRecoveryService` does not exist.

- [x] **Step 3: Implement the minimal recovery service**

Add immutable `ObserverAccount`/`ObserverTarget` DTOs, a narrow read-only client
protocol, database discovery with strict bounds, local decryption, account identity
verification, and per-target snapshot reads. Return only subscriptions and summary
counts; never persist raw Gate data or advance execution state.

```python
@dataclass(frozen=True, slots=True)
class ObserverAccount:
    connection_id: int
    user_id: str
    api_key: str
    api_secret: str
    contracts: tuple[str, ...]
    run_ids: tuple[int, ...]

@dataclass(frozen=True, slots=True)
class ObserverRecoveryResult:
    accounts: tuple[ObserverAccount, ...]
    active_runs: int
    active_contracts: int

class ObserverRecoveryService:
    async def recover(self) -> ObserverRecoveryResult: ...
```

- [x] **Step 4: Run GREEN**

Run: `pytest -q backend/tests/test_observer_recovery.py backend/tests/test_gate_recovery_snapshot.py`

- [x] **Step 5: Commit**

Run: `git add backend/app/services/observer_recovery.py backend/tests/test_observer_recovery.py && git commit -m "Recover observer state with read-only Gate access"`

### Task 5: Single-owner worker orchestration and notifications

**Files:**
- Modify: `backend/app/core/config.py`
- Create: `backend/app/worker.py`
- Create: `backend/tests/test_observer_worker.py`
- Modify: `backend/tests/test_notification_outbox.py`

- [x] **Step 1: Write failing orchestration tests**

Test fail-closed settings, disabled-by-default startup, lease acquisition/renewal/release,
no Gate connection without ownership, `starting -> reconciling -> observing`, REST
before every initial/reconnected stream, immediate stop on lease loss, pause after three
REST cycles, reconnect delays `1,2,5,10,30`, graceful SIGTERM/cancellation, and no
order-coordinator imports. Verify deduplicated PushPlus events for disconnect/recovery,
lease loss, identity mismatch, malformed data, and worker recovery.

- [x] **Step 2: Run RED**

Run: `pytest -q backend/tests/test_observer_worker.py backend/tests/test_notification_outbox.py`

Expected: FAIL because observer settings and worker entry point do not exist.

- [x] **Step 3: Implement the minimal daemon**

Add bounded settings and `ObserverWorker.run`. Own the lease, claim runtime status,
perform recovery, start one stream session per recovered account, renew the lease in a
separate task, reconnect only after fresh recovery, update low-frequency health, and
enqueue safe outbox events. `python -m app.worker` exits cleanly when disabled and uses
only TestNet observer dependencies.

```python
class Settings(BaseSettings):
    execution_worker_enabled: bool = False
    execution_worker_lease_ttl_seconds: int = 10
    execution_worker_renew_interval_seconds: float = 3.0
    execution_worker_stale_seconds: float = 5.0

class ObserverWorker:
    async def run(self, stop: asyncio.Event) -> None: ...

async def run_worker(settings: Settings | None = None) -> int: ...
```

- [x] **Step 4: Run GREEN**

Run: `pytest -q backend/tests/test_observer_worker.py backend/tests/test_worker_runtime.py backend/tests/test_notification_outbox.py`

- [x] **Step 5: Commit**

Run: `git add backend/app/core/config.py backend/app/worker.py backend/tests && git commit -m "Run single-owner TestNet observer worker"`

### Task 6: Redacted web status and deployment

**Files:**
- Create: `backend/app/api/worker.py`
- Create: `backend/app/schemas/worker.py`
- Modify: `backend/app/main.py`
- Create: `backend/tests/test_worker_api.py`
- Modify: `frontend/src/api/client.ts`
- Modify: `frontend/src/pages/OverviewPage.tsx`
- Modify: `frontend/src/pages/operational-pages.test.tsx`
- Modify: `compose.yaml`
- Modify: `.env.example`
- Modify: `README.md`

- [x] **Step 1: Write failing API/UI/deployment tests**

Require authenticated `GET /api/worker/status`, redacted fields, offline derivation from
lease/heartbeat, and a dashboard card that distinguishes disabled, reconciling,
observing, stale, paused, and error. Assert Compose has a non-root worker sharing only
the data volume, `EXECUTION_WORKER_ENABLED=false` by default, no published worker port,
and no live or configurable WebSocket URL.

- [x] **Step 2: Run RED**

Run: `pytest -q backend/tests/test_worker_api.py && cd frontend && npm test -- --run src/pages/operational-pages.test.tsx`

Expected: FAIL because the status endpoint, UI card, and worker service do not exist.

- [x] **Step 3: Implement the minimal status surface and deployment**

Add the read-only API, dashboard polling card, Compose worker service using
`python -m app.worker`, and documented fail-closed configuration. State clearly that
this release observes only and the existing smoke CLI is the sole explicit write path.

```python
@router.get("/worker/status", response_model=WorkerStatusResponse)
def get_worker_status(request: Request) -> WorkerStatusResponse:
    return WorkerStatusResponse.model_validate(
        WorkerRuntimeRepository(request.app.state.database).public_status(
            enabled=request.app.state.settings.execution_worker_enabled,
        )
    )
```

```ts
export type WorkerStatus = {
  enabled: boolean
  phase: 'stopped' | 'starting' | 'reconciling' | 'observing' | 'paused' | 'error'
  online: boolean
  environment: 'testnet'
  observer_only: true
  active_runs: number
  active_contracts: number
  consecutive_rest_failures: number
  last_heartbeat_at: string | null
  last_ws_message_at: string | null
  last_rest_success_at: string | null
  last_error_code: string | null
}
```

- [x] **Step 4: Run GREEN**

Run: `pytest -q backend/tests/test_worker_api.py backend/tests/test_system_api.py`

Run: `cd frontend && npm test -- --run && npm run build`

Run: `docker compose config --quiet`

- [x] **Step 5: Commit**

Run: `git add backend frontend compose.yaml .env.example README.md && git commit -m "Expose and deploy observer worker health"`

### Task 7: Release verification

**Files:**
- Modify: `docs/superpowers/plans/2026-08-10-gate-testnet-observer-worker.md`

- [x] **Step 1: Run complete automated verification**

Run: `pytest -q backend/tests`

Run: `cd frontend && npm test -- --run && npm run build`

Run: `python3 -m compileall -q backend/app`

Run: `docker compose config --quiet`

Run: `git diff --check`

- [x] **Step 2: Verify capability isolation and sensitive-data hygiene**

Run focused source scans proving `app.worker`, `observer_recovery`, and stream modules do
not import order coordinators or contain POST/PUT/DELETE Gate calls; scan tracked files
for standalone 32/64-character hexadecimal credentials, private keys, server passwords,
and long token assignments. Only explicit fake fixtures may match.

- [x] **Step 3: Verify the observer contract**

Run deterministic integration fixtures proving a lease owner performs recovery before
subscription, reports stale after five seconds, recovers through a fresh REST snapshot,
and leaves every execution-domain table byte-for-byte unchanged.

- [x] **Step 4: Mark checklist complete and commit**

Update every completed checkbox in this plan.

Run: `git add docs/superpowers/plans/2026-08-10-gate-testnet-observer-worker.md && git commit -m "Verify Gate TestNet observer worker"`
