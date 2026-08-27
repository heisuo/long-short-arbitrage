# Position Audit Trigger Health and Dynamic Cross Layers Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make cross-symbol target selection and sizing use executable-price floating-loss depth, exclude same-contract pseudo cross-symbol groups, and expose five-second position-audit trigger health with exact peak/extremum and callback prices.

**Architecture:** Keep WebSocket quotes and the live worker as the only trading decision source. Reuse the persisted cycle tracker rows for audit data, add one nullable exact take-profit peak-price field, and have the API project those rows into explicit health states; the frontend only polls and renders the projection. Preserve legacy cross-symbol database columns for compatibility, but write the dynamic floating-loss depth into both legacy layer fields so selection, sizing, persistence, and display agree.

**Tech Stack:** Python 3.10+, FastAPI, SQLAlchemy 2, Alembic, pytest, React 19, TypeScript 5.9, Vitest, Testing Library, Vite.

**Spec:** `docs/superpowers/specs/2026-08-27-position-audit-trigger-health-dynamic-cross-layers-design.md`

## Global Constraints

- Long floating-loss depth uses executable `bid`; short floating-loss depth uses executable `ask`.
- A batch counts only when `remaining_quantity > 0`; equality with entry price is not a loss.
- Cross-symbol target selection and share both use the same dynamic depth `D`; `share = 1 / (2 * D)`.
- Source-tail notional continues to use fixed source fill quantity, contract multiplier, and source fill price; target conversion continues to use fixed target base reference price.
- Rounded target quantity remains half-up to the target size step with an absolute minimum of one contract.
- `source.contract == target.contract` never creates or displays a cross-symbol group and never falls back to a second-best target.
- Tracking groups may replan and reset metrics; prepared, submitting, draining, unknown, partially filled, or filled work remains frozen.
- The audit UI polls every 5,000 milliseconds; a snapshot older than 15,000 milliseconds is stale.
- The audit request path must not call Gate REST or create a new per-tick history table.
- Cross-symbol combined PnL continues to use rates and USDT values; it does not invent a single cross-symbol peak price.
- No production restart, GitHub push, or live order is authorized by this implementation plan.

## File Structure

### Domain and coordinator

- `backend/app/domain/execution/types.py`: rename the quantity-plan layer field to the dynamic loss-depth meaning.
- `backend/app/domain/execution/group_aggregation.py`: derive share and quantity from `target_loss_layers`.
- `backend/app/services/group_cross_symbol_coordinator.py`: publish, persist, and plan with dynamic loss depth; exclude same-contract source plans.
- `backend/tests/test_group_aggregation.py`: pure depth boundary and share tests.
- `backend/tests/test_group_cross_symbol_coordinator.py`: coordinator replan, reset/freeze, and self-target cancellation tests.

### Exact take-profit peak persistence

- `backend/alembic/versions/20260827_20_take_profit_peak_price.py`: add/drop the nullable runtime column.
- `backend/app/models.py`: map `ExecutionCycleRuntime.take_profit_peak_price`.
- `backend/app/core/schema_compat.py`: register a frozen head validator for revision `20260827_20`.
- `backend/app/services/execution_state.py`: carry the prior exact peak price in `SideExecutionState`.
- `backend/app/services/execution_projection.py`: hydrate the peak price from the runtime row.
- `backend/app/services/execution_actions.py`: choose the current market price only when the peak rate advances.
- `backend/app/services/execution_repository.py`: validate, persist, hand off, and clear the peak price atomically with tracker state.
- `backend/tests/test_execution_worker_models.py`: repository persistence and reset tests.
- `backend/tests/test_execution_live_runtime.py`: projection/action path regression for peak advance and preservation.
- `backend/tests/test_execution_migrations.py`: head revision, upgrade, downgrade, and frozen-schema checks.
- `backend/tests/test_notification_models.py`: update the expected database head.

### Audit API

- `backend/app/schemas/position_audit.py`: add trigger-health response models.
- `backend/app/api/position_audit.py`: map tracker invariants to audit states, filter same-contract groups, and expose dynamic target depth.
- `backend/tests/test_position_audit_api.py`: waiting/tracking/unavailable response tests.
- `backend/tests/test_cross_symbol_audit.py`: dynamic layer display and active/terminal self-group filtering tests.

### Frontend

- `frontend/src/pages/PositionAuditPage.tsx`: add health types/cards, stale handling, self-group defense, dynamic-depth copy, and five-second polling.
- `frontend/src/pages/StrategyGroupEditorPage.tsx`: replace the obsolete “target active layers” explanation.
- `frontend/src/styles/global.css`: add compact trigger-health and stale-state presentation.
- `frontend/src/pages/position-audit.test.tsx`: rendering, stale, self-filter, copy, and polling tests.

---

### Task 1: Dynamic Cross-Symbol Depth and Same-Contract Exclusion

**Files:**
- Modify: `backend/app/domain/execution/types.py:202-206`
- Modify: `backend/app/domain/execution/group_aggregation.py:116-164`
- Modify: `backend/app/services/group_cross_symbol_coordinator.py:48-56,220-304,339-474`
- Modify: `backend/tests/test_group_aggregation.py:40-236`
- Modify: `backend/tests/test_group_cross_symbol_coordinator.py:42-325`

**Interfaces:**
- Consumes: `floating_loss_layer_count(batches, side, close_price) -> int` and fresh `ExecutableQuote.bid/ask`.
- Produces: `plan_cross_symbol_quantity(..., target_loss_layers: int, ...) -> CrossSymbolQuantityPlan`, whose `target_loss_layers`, `selection_share`, `raw_target_quantity`, and `target_quantity` all refer to the same dynamic depth.
- Persists: legacy `max_loss_layers`, `target_loss_layers`, and `target_active_layers` with the same dynamic integer for new tracking plans.

- [ ] **Step 1: Add the pure dynamic-depth quantity tests**

Add tests that use six and seven dynamic loss layers while keeping all contract values fixed:

```python
def test_target_quantity_share_uses_dynamic_floating_loss_depth():
    six = plan_cross_symbol_quantity(
        source_quantity=D("3"),
        source_contract_multiplier=D("0.001"),
        source_entry_price=D("10000"),
        target_contract_multiplier=D("0.01"),
        target_reference_price=D("50"),
        target_loss_layers=6,
        size_step=D("1"),
    )
    seven = plan_cross_symbol_quantity(
        source_quantity=D("3"),
        source_contract_multiplier=D("0.001"),
        source_entry_price=D("10000"),
        target_contract_multiplier=D("0.01"),
        target_reference_price=D("50"),
        target_loss_layers=7,
        size_step=D("1"),
    )

    assert six.selection_share == D("0.083333333333333333")
    assert seven.selection_share == D("0.071428571428571429")
    assert six.target_loss_layers == 6
    assert seven.target_loss_layers == 7
```

Extend the executable-price count test with equality and a six-to-seven boundary:

```python
prices = tuple(BatchQuote(index, D("1"), D(str(100 + index))) for index in range(1, 11))
assert floating_loss_layer_count(prices, side=Side.LONG, close_price=D("104.5")) == 6
assert floating_loss_layer_count(prices, side=Side.LONG, close_price=D("103.5")) == 7
assert floating_loss_layer_count((BatchQuote(1, D("1"), D("100")),), side=Side.LONG, close_price=D("100")) == 0
assert floating_loss_layer_count((BatchQuote(1, D("1"), D("100")),), side=Side.SHORT, close_price=D("100")) == 0
```

- [ ] **Step 2: Run the pure tests and verify they fail for the old parameter/field**

Run:

```bash
cd backend
python -m pytest tests/test_group_aggregation.py -q
```

Expected: FAIL because `target_loss_layers` is not accepted and `CrossSymbolQuantityPlan.target_loss_layers` does not exist.

- [ ] **Step 3: Rename the domain quantity-plan input and output**

Change the dataclass and planner to the explicit dynamic meaning:

```python
@dataclass(frozen=True)
class CrossSymbolQuantityPlan:
    target_loss_layers: int
    selection_share: Decimal
    raw_target_quantity: Decimal
    target_quantity: Decimal
```

```python
def plan_cross_symbol_quantity(
    *,
    source_quantity: Decimal,
    source_contract_multiplier: Decimal,
    source_entry_price: Decimal,
    target_contract_multiplier: Decimal,
    target_reference_price: Decimal,
    target_loss_layers: int,
    size_step: Decimal,
) -> CrossSymbolQuantityPlan:
    if type(target_loss_layers) is not int:
        raise TypeError("target_loss_layers must be an integer")
    if not 1 <= target_loss_layers <= 31:
        raise ValueError("target_loss_layers must be from 1 to 31")
    share = Fraction(1, 2 * target_loss_layers)
    # Keep the existing exact Fraction notional conversion and half-up sizing.
    return CrossSymbolQuantityPlan(
        target_loss_layers=target_loss_layers,
        selection_share=_fraction_decimal(share),
        raw_target_quantity=_fraction_decimal(raw),
        target_quantity=validated_execution_decimal(
            "target_quantity", _fraction_decimal(target)
        ),
    )
```

Update every domain test call from `target_active_layers=` to `target_loss_layers=` and rename the invalid-input test to `test_target_loss_layers_are_bounded_integers`.

- [ ] **Step 4: Run the pure tests and verify they pass**

Run:

```bash
cd backend
python -m pytest tests/test_group_aggregation.py -q
```

Expected: PASS.

- [ ] **Step 5: Add coordinator tests for price-only depth changes**

In `test_group_cross_symbol_coordinator.py`, seed BTC long quotes first at bid `101.5` and then at bid `100.5`. The fixture entries are `101` and `102`, so the target depth changes from one to two without a fill:

```python
first = coordinator.refresh()
assert first[0].target_loss_layers == 1
assert first[0].target_active_layers == 1
assert first[0].selection_share == Decimal("0.5")

await hub.publish(market("trade", "BTC_USDT", price="100.5"))
await hub.publish(market("book_ticker", "BTC_USDT", bid="100.5", ask="101"))
second = coordinator.refresh()

assert second[0].id == first[0].id
assert second[0].target_loss_layers == 2
assert second[0].target_active_layers == 2
assert second[0].selection_share == Decimal("0.25")
assert second[0].peak_profit_rate == Decimal("0")
assert second[0].active_tier is None
```

The test must advance tracking metrics between refreshes so the final assertions prove that a dynamic-depth replan resets the prior peak and tier.

In the same test module, freeze a fresh tracking group with `repository.freeze_and_lock(...)`, cross the same price boundary, call `refresh()`, and assert its `status`, `target_loss_layers`, `selection_share`, `target_quantity`, and `version` are unchanged. This is the representative coordinator check for all states protected by the existing `current.status != "tracking"` freeze branch.

- [ ] **Step 6: Add a coordinator test that cancels a tracking self-group**

Create a repository `CrossSymbolTrackingPlan` whose source and target are both the fixture BTC contract, source batch is BTC batch 2, and target reference is BTC batch 1. Persist it as `tracking`, call `coordinator.refresh()`, and assert:

```python
assert repository.group(self_group.id).status == "canceled"
assert ids["BTC_USDT:batch:2"] not in coordinator.active_source_batch_ids()
```

Also assert the coordinator does not create a second-best ETH target for that BTC source while the globally selected maximum target remains BTC.

- [ ] **Step 7: Run the coordinator tests and verify the old behavior fails**

Run:

```bash
cd backend
python -m pytest tests/test_group_cross_symbol_coordinator.py -q
```

Expected: FAIL because the coordinator uses `context.active_layers` for share/persistence and retains same-contract plans.

- [ ] **Step 8: Make coordinator persistence and planning use dynamic depth**

Keep `TargetCandidate.active_layers` only as a validation ceiling, but publish and compare the dynamic value:

```python
unchanged = (
    prior is not None
    and prior.selected_symbol_id == context.symbol_id
    and prior.selected_side == context.side
    and prior.max_loss_layers == candidate.loss_layers
    and prior.target_active_layers == candidate.loss_layers
    and prior.candidate_digest == digest
    and prior.target_reference_version == context.reference_version
)
```

```python
persisted = self._repository.publish_candidate_snapshot(
    strategy_group_id=self._group_id,
    selected_symbol_id=context.symbol_id,
    selected_contract=context.contract,
    selected_side=context.side,
    max_loss_layers=candidate.loss_layers,
    target_active_layers=candidate.loss_layers,
    candidate_digest=digest,
    target_reference_version=context.reference_version,
    expected_version=prior_version,
)
```

Exclude same-contract plans before source PnL and minimum-contract checks:

```python
if (
    not source.source_enabled
    or source.contract == target.contract
    or source.tail_batch_id == target.reference_batch_id
):
    continue
```

Plan and persist with one depth value:

```python
target_plan = plan_cross_symbol_quantity(
    source_quantity=source.tail_quantity,
    source_contract_multiplier=source.multiplier,
    source_entry_price=source.tail_price,
    target_contract_multiplier=target.multiplier,
    target_reference_price=target.reference_price,
    target_loss_layers=target_losses,
    size_step=target.size_step,
)

plan = CrossSymbolTrackingPlan(
    # existing identity and notional fields remain unchanged
    target_loss_layers=target_losses,
    target_active_layers=target_losses,
    selection_share=target_plan.selection_share,
    raw_target_quantity=target_plan.raw_target_quantity,
    target_quantity=target_plan.target_quantity,
    # existing versions remain unchanged
)
```

Do not change the branch that skips replanning when `current.status != "tracking"`.

- [ ] **Step 9: Run domain, repository, and coordinator tests**

Run:

```bash
cd backend
python -m pytest tests/test_group_aggregation.py tests/test_group_aggregation_repository.py tests/test_group_cross_symbol_coordinator.py -q
```

Expected: PASS. Update repository fixtures so new plans use equal `target_loss_layers` and `target_active_layers`, with share derived from that equal value.

- [ ] **Step 10: Commit the dynamic-depth behavior**

```bash
git add backend/app/domain/execution/types.py backend/app/domain/execution/group_aggregation.py backend/app/services/group_cross_symbol_coordinator.py backend/tests/test_group_aggregation.py backend/tests/test_group_aggregation_repository.py backend/tests/test_group_cross_symbol_coordinator.py
git commit -m "fix: derive cross-symbol share from dynamic loss depth"
```

---

### Task 2: Persist Exact Take-Profit Peak Price

**Files:**
- Create: `backend/alembic/versions/20260827_20_take_profit_peak_price.py`
- Modify: `backend/app/models.py:645-771`
- Modify: `backend/app/core/schema_compat.py:1775-1840,2520-2590`
- Modify: `backend/app/services/execution_state.py:87-115`
- Modify: `backend/app/services/execution_projection.py:515-550`
- Modify: `backend/app/services/execution_actions.py:45-65,552-583`
- Modify: `backend/app/services/execution_repository.py:2188-2213,3540-3585,3711-3815,4008-4040,8880-8990,9090-9130,9250-9290`
- Modify: `backend/tests/test_execution_worker_models.py:45-124`
- Modify: `backend/tests/test_execution_live_runtime.py`
- Modify: `backend/tests/test_execution_migrations.py`
- Modify: `backend/tests/test_notification_models.py:14-24`

**Interfaces:**
- Produces: `ExecutionCycleRuntime.take_profit_peak_price: Decimal | None`.
- Carries: `SideExecutionState.take_profit_peak_price: Decimal | None`.
- Extends: `ExecutionRepository.update_cycle_trackers(..., take_profit_peak_price: Decimal | None, ...)`.
- Preserves: old rows may contain `NULL`; new worker decisions fill it when a positive peak is observed.

- [ ] **Step 1: Add migration tests for the new head and column**

Update exact head assertions from `20260825_19` to `20260827_20`. Add a test that upgrades to revision 19, confirms the column is absent, upgrades to head, and confirms it is nullable:

```python
command.upgrade(config, "20260825_19")
assert "take_profit_peak_price" not in {
    item["name"] for item in inspect(database.engine).get_columns("execution_cycle_runtime")
}

command.upgrade(config, "head")
columns = {
    item["name"]: item
    for item in inspect(database.engine).get_columns("execution_cycle_runtime")
}
assert columns["take_profit_peak_price"]["nullable"] is True
```

Add downgrade coverage that returns to revision 19 and proves the new column is removed while existing runtime columns remain.

- [ ] **Step 2: Run the migration tests and verify they fail before the revision exists**

Run:

```bash
cd backend
python -m pytest tests/test_execution_migrations.py tests/test_notification_models.py -q
```

Expected: FAIL because `20260827_20` and the new column are missing.

- [ ] **Step 3: Add revision 20 and the frozen schema validator**

Create the migration:

```python
"""Add exact take-profit peak price to cycle runtime.

Revision ID: 20260827_20
Revises: 20260825_19
Create Date: 2026-08-27 12:00:00
"""

from alembic import op
import sqlalchemy as sa

revision = "20260827_20"
down_revision = "20260825_19"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "execution_cycle_runtime",
        sa.Column("take_profit_peak_price", sa.String(38), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("execution_cycle_runtime", "take_profit_peak_price")
```

In `schema_compat.py`, create `trigger_audit_health_schema_mismatch()` by cloning the revision-19 strategy-group/cross-symbol metadata, appending a nullable `String(38)` column to `execution_cycle_runtime`, applying the existing CanonicalDecimal-to-String normalization to cross-symbol tables, and calling `_frozen_schema_mismatch(...)`:

```python
def trigger_audit_health_schema_mismatch(connection: Connection) -> str | None:
    metadata = MetaData()
    for table in STRATEGY_GROUP_METADATA.tables.values():
        table.to_metadata(metadata)
    from app.models import Base

    for table_name in (
        "group_target_selections",
        "cross_symbol_aggregate_groups",
        "cross_symbol_aggregate_legs",
        "execution_quantity_locks",
        "cross_symbol_batch_allocations",
        "cross_symbol_leg_fills",
    ):
        Base.metadata.tables[table_name].to_metadata(metadata)
    metadata.tables["execution_cycle_runtime"].append_column(
        Column("take_profit_peak_price", String(38), nullable=True)
    )
    from app.core.sql_types import CanonicalDecimal

    for table_name in (
        "cross_symbol_aggregate_groups",
        "cross_symbol_aggregate_legs",
        "execution_quantity_locks",
        "cross_symbol_batch_allocations",
        "cross_symbol_leg_fills",
    ):
        for column in metadata.tables[table_name].columns:
            if isinstance(column.type, CanonicalDecimal):
                column.type = String(38)
    return _frozen_schema_mismatch(
        connection,
        metadata,
        versioned=True,
        sqlite_schema_objects=_TRADING_CONNECTION_SQLITE_SCHEMA_OBJECTS,
    )
```

Register:

```python
REVISION_SCHEMA_VALIDATORS["20260827_20"] = trigger_audit_health_schema_mismatch
```

Do not add the column to `EXECUTION_WORKER_METADATA`; revision 11 must remain a frozen description of revision 11.

Add `20260827_20_take_profit_peak_price.py` to the migration-asset test list. Keep `20260825_19_cross_symbol_aggregates.py` in that list and as the new revision's `down_revision`.

- [ ] **Step 4: Map the model and run migration tests**

Add beside `take_profit_target_price`:

```python
take_profit_peak_price: Mapped[Decimal | None] = mapped_column(
    CanonicalDecimal(), nullable=True
)
```

Run:

```bash
cd backend
python -m pytest tests/test_execution_migrations.py tests/test_notification_models.py -q
```

Expected: PASS with head revision `20260827_20` and no SQLAlchemy metadata diff.

- [ ] **Step 5: Add repository tests for exact peak write, preservation, and reset**

Extend `test_cycle_state_persists_exact_replenishment_and_take_profit_targets`:

```python
updated = repository.update_cycle_trackers(
    1,
    expected_cycle_version=1,
    expected_runtime_version=runtime.version,
    next_layer=2,
    armed=True,
    extremum_price=Decimal("120"),
    replenishment_target_price=Decimal("120.60"),
    peak_profit_rate=Decimal("2.20"),
    active_tier=2,
    take_profit_peak_price=Decimal("121.42"),
    take_profit_target_price=Decimal("118.80"),
    base_exit_entitlement_carry=Decimal("0"),
    last_market_at=NOW,
)
assert updated.runtime.take_profit_peak_price == Decimal("121.42")
```

Add validation assertions:

```python
with pytest.raises(RepositoryValidationError, match="peak price"):
    repository.update_cycle_trackers(..., peak_profit_rate=Decimal("2.20"), take_profit_peak_price=None, ...)

with pytest.raises(RepositoryValidationError, match="zero peak"):
    repository.update_cycle_trackers(..., peak_profit_rate=Decimal("0"), take_profit_peak_price=Decimal("121"), ...)
```

Add or extend a fill/reset test to assert `runtime.take_profit_peak_price is None` when tracker state resets.

- [ ] **Step 6: Run repository model tests and verify the new argument is missing**

Run:

```bash
cd backend
python -m pytest tests/test_execution_worker_models.py -q
```

Expected: FAIL because the model/repository update path does not persist the new value.

- [ ] **Step 7: Carry and hydrate the exact peak price**

Add to `SideExecutionState`:

```python
take_profit_peak_price: Decimal | None = None
```

In `ExecutionProjectionLoader`, populate it from the matching runtime row:

```python
SideExecutionState(
    # existing fields
    take_profit_tracker=tracker,
    take_profit_peak_price=runtime.take_profit_peak_price,
    # existing rolling-base fields
)
```

This field is passive state; engine `replace(...)` calls preserve it without changing trading decisions.

- [ ] **Step 8: Add and test a deterministic peak-price transition helper**

Add a module-level helper in `execution_actions.py`:

```python
def take_profit_peak_price_after_projection(
    *,
    prior_peak_rate: Decimal,
    prior_peak_price: Decimal | None,
    projected_peak_rate: Decimal,
    market_price: Decimal,
) -> Decimal | None:
    if projected_peak_rate == Decimal("0"):
        return None
    if projected_peak_rate > prior_peak_rate or prior_peak_price is None:
        return market_price
    return prior_peak_price
```

Add focused tests proving:

```python
assert take_profit_peak_price_after_projection(
    prior_peak_rate=Decimal("1"),
    prior_peak_price=Decimal("110"),
    projected_peak_rate=Decimal("2"),
    market_price=Decimal("112"),
) == Decimal("112")
assert take_profit_peak_price_after_projection(
    prior_peak_rate=Decimal("2"),
    prior_peak_price=Decimal("112"),
    projected_peak_rate=Decimal("2"),
    market_price=Decimal("111"),
) == Decimal("112")
assert take_profit_peak_price_after_projection(
    prior_peak_rate=Decimal("2"),
    prior_peak_price=Decimal("112"),
    projected_peak_rate=Decimal("0"),
    market_price=Decimal("100"),
) is None
assert take_profit_peak_price_after_projection(
    prior_peak_rate=Decimal("2"),
    prior_peak_price=None,
    projected_peak_rate=Decimal("2"),
    market_price=Decimal("111"),
) == Decimal("111")
```

Use the helper before `update_cycle_trackers`, reading the prior side from `loaded.state.sides` and passing `loaded.state.market.last_price`. The `prior_peak_price is None` branch safely backfills active tracker rows created before revision 20 on their first fresh worker decision.

- [ ] **Step 9: Persist and clear peak price atomically**

Extend `update_cycle_trackers` with `take_profit_peak_price`. Enforce:

```python
if peak == ZERO:
    if take_profit_peak_price is not None:
        raise RepositoryValidationError("zero peak cannot retain a peak price")
    take_profit_peak = None
else:
    if take_profit_peak_price is None:
        raise RepositoryValidationError("positive peak requires a peak price")
    take_profit_peak = _canonical_positive_decimal(
        "take_profit_peak_price", take_profit_peak_price
    )
```

Write `runtime.take_profit_peak_price = take_profit_peak` in the same transaction as `cycle.peak_profit_rate`, tier, target, and `last_market_at`.

At every repository tracker reset that currently sets both `cycle.peak_profit_rate = ZERO` and `runtime.take_profit_target_price = None`, also set:

```python
runtime.take_profit_peak_price = None
```

In executable aggregate-exit handoff, when `handoff.peak_rate > ZERO`, persist the fill price that created the new tracker:

```python
runtime.take_profit_peak_price = order.average_fill_price
```

- [ ] **Step 10: Run peak persistence and execution-path tests**

Run:

```bash
cd backend
python -m pytest tests/test_execution_worker_models.py tests/test_execution_live_runtime.py -q
```

Expected: PASS. Existing trading actions and order quantities remain unchanged.

- [ ] **Step 11: Commit exact peak persistence**

```bash
git add backend/alembic/versions/20260827_20_take_profit_peak_price.py backend/app/models.py backend/app/core/schema_compat.py backend/app/services/execution_state.py backend/app/services/execution_projection.py backend/app/services/execution_actions.py backend/app/services/execution_repository.py backend/tests/test_execution_worker_models.py backend/tests/test_execution_live_runtime.py backend/tests/test_execution_migrations.py backend/tests/test_notification_models.py
git commit -m "feat: persist exact take-profit peak price"
```

---

### Task 3: Position-Audit Trigger Health and Self-Group Filtering

**Files:**
- Modify: `backend/app/schemas/position_audit.py:80-135`
- Modify: `backend/app/api/position_audit.py:45-178,630-778`
- Modify: `backend/tests/test_position_audit_api.py`
- Modify: `backend/tests/test_cross_symbol_audit.py`

**Interfaces:**
- Produces: `PositionLayerSideResponse.trigger_health: TriggerHealthResponse`.
- Produces: explicit `waiting_zone | tracking_callback | unavailable` status for take profit and replenishment.
- Preserves: decimal values as canonical plain strings and timestamps as UTC datetimes.

- [ ] **Step 1: Add schema expectations to API tests**

Seed one long side as active take-profit tracking and replenishment tracking:

```python
cycle.armed = True
cycle.extremum_price = Decimal("118")
cycle.peak_profit_rate = Decimal("2.2")
cycle.active_tier = 2
runtime.replenishment_armed = True
runtime.replenishment_target_price = Decimal("118.6")
runtime.active_tier_snapshot = 2
runtime.take_profit_peak_price = Decimal("123.4")
runtime.take_profit_target_price = Decimal("121.7")
runtime.last_market_at = NOW
```

Assert `/api/position-audit/layers` returns:

```python
assert long_side["trigger_health"] == {
    "observed_at": "2026-08-11T05:00:00Z",
    "take_profit": {
        "status": "tracking_callback",
        "zone_reached": True,
        "active_tier": 2,
        "peak_profit_rate": "2.2",
        "peak_price": "123.4",
        "callback_trigger_price": "121.7",
    },
    "replenishment": {
        "status": "tracking_callback",
        "zone_reached": True,
        "next_layer": cycle.next_layer,
        "extremum_price": "118",
        "callback_trigger_price": "118.6",
    },
}
```

Add a waiting-side assertion with false flags and null prices. Add a corrupted-field test where cycle/runtime tier snapshots disagree and both audit blocks return `unavailable` rather than inferred values.

- [ ] **Step 2: Add cross-symbol API tests for dynamic depth and self filtering**

Change the normal fixture plan so `target_loss_layers == target_active_layers == 2` and `selection_share == Decimal("0.25")`. Assert both `target_loss_layers` and `target_layer_count` serialize as `2`.

Persist a same-contract group and assert `_cross_symbol_aggregate_audit(...) == []` when it is active. Mark it terminal and assert the latest-terminal fallback also returns `[]`.

- [ ] **Step 3: Run API tests and verify the response fields/filter are missing**

Run:

```bash
cd backend
python -m pytest tests/test_position_audit_api.py tests/test_cross_symbol_audit.py -q
```

Expected: FAIL because `trigger_health` is absent, layer display uses the legacy active-layer field, and self-groups are returned.

- [ ] **Step 4: Define the trigger-health response models**

Add:

```python
TriggerStatus = Literal["waiting_zone", "tracking_callback", "unavailable"]


class TakeProfitTriggerHealthResponse(BaseModel):
    status: TriggerStatus
    zone_reached: bool
    active_tier: int | None
    peak_profit_rate: str
    peak_price: str | None
    callback_trigger_price: str | None


class ReplenishmentTriggerHealthResponse(BaseModel):
    status: TriggerStatus
    zone_reached: bool
    next_layer: int
    extremum_price: str | None
    callback_trigger_price: str | None


class TriggerHealthResponse(BaseModel):
    observed_at: datetime | None
    take_profit: TakeProfitTriggerHealthResponse
    replenishment: ReplenishmentTriggerHealthResponse
```

Add `trigger_health: TriggerHealthResponse` to `PositionLayerSideResponse`.

- [ ] **Step 5: Map persisted invariants to explicit audit states**

Add `_trigger_health(cycle, runtime) -> TriggerHealthResponse`.

Take-profit mapping:

```python
tp_tracking = (
    cycle.active_tier is not None
    and runtime is not None
    and runtime.active_tier_snapshot == cycle.active_tier
    and runtime.take_profit_peak_price is not None
    and runtime.take_profit_target_price is not None
)
tp_waiting = (
    cycle.active_tier is None
    and runtime is not None
    and runtime.active_tier_snapshot is None
    and runtime.take_profit_target_price is None
)
```

Replenishment mapping:

```python
replenishment_tracking = (
    cycle.armed
    and cycle.extremum_price is not None
    and runtime is not None
    and runtime.replenishment_armed
    and runtime.replenishment_target_price is not None
)
replenishment_waiting = (
    not cycle.armed
    and cycle.extremum_price is None
    and runtime is not None
    and not runtime.replenishment_armed
    and runtime.replenishment_target_price is None
)
```

If neither invariant matches, return `unavailable` with `zone_reached=False` and null unsafe price fields. Always return the persisted peak rate string; set `observed_at` from `runtime.last_market_at` when runtime exists.

- [ ] **Step 6: Filter self-groups in both audit queries and expose dynamic depth**

Add this predicate to the active query and latest-terminal fallback:

```python
CrossSymbolAggregateGroup.source_contract
!= CrossSymbolAggregateGroup.target_contract
```

Return the dynamic field:

```python
target_layer_count=aggregate.target_loss_layers
```

Attach `_trigger_health(cycle, runtime)` while building each `PositionLayerSideResponse`.

- [ ] **Step 7: Run API tests**

Run:

```bash
cd backend
python -m pytest tests/test_position_audit_api.py tests/test_cross_symbol_audit.py -q
```

Expected: PASS.

- [ ] **Step 8: Commit the audit API**

```bash
git add backend/app/schemas/position_audit.py backend/app/api/position_audit.py backend/tests/test_position_audit_api.py backend/tests/test_cross_symbol_audit.py
git commit -m "feat: expose position trigger health audit"
```

---

### Task 4: Five-Second Frontend Health Display

**Files:**
- Modify: `frontend/src/pages/PositionAuditPage.tsx:40-310`
- Modify: `frontend/src/pages/StrategyGroupEditorPage.tsx:195-205`
- Modify: `frontend/src/styles/global.css:323-340`
- Modify: `frontend/src/pages/position-audit.test.tsx`

**Interfaces:**
- Consumes: `side.trigger_health` from Task 3.
- Produces: health cards with exact price strings, a stale warning after 15 seconds, defensive self-group removal, and a 5-second poll.

- [ ] **Step 1: Extend frontend fixtures and add rendering assertions**

Add this fixture to the long side:

```typescript
trigger_health: {
  observed_at: '2026-08-27T05:00:00Z',
  take_profit: {
    status: 'tracking_callback',
    zone_reached: true,
    active_tier: 2,
    peak_profit_rate: '2.2',
    peak_price: '123.4',
    callback_trigger_price: '121.7',
  },
  replenishment: {
    status: 'tracking_callback',
    zone_reached: true,
    next_layer: 3,
    extremum_price: '118',
    callback_trigger_price: '118.6',
  },
},
```

Add assertions for these exact user-facing strings:

```typescript
expect(screen.getByText('第2档回调跟踪中')).toBeInTheDocument()
expect(screen.getByText(/峰值收益率 2.2% · 峰值价格 123.4 · 回调价 121.7/)).toBeInTheDocument()
expect(screen.getByText('第3层回调跟踪中')).toBeInTheDocument()
expect(screen.getByText(/极值价格 118 · 回调价 118.6/)).toBeInTheDocument()
```

Add waiting fixtures and assert `尚未进入止盈区间` and `尚未进入下一补仓区间`.

- [ ] **Step 2: Add stale, self-filter, and polling tests**

Use fake time:

```typescript
vi.useFakeTimers()
vi.setSystemTime(new Date('2026-08-27T05:00:16Z'))
```

Assert a snapshot at `05:00:00Z` displays `行情状态已过期`.

Add a cross-symbol item with identical source and target contracts and assert its `目标 SOXL_USDT` text is absent while a real `ETH_USDT -> BTC_USDT` item remains.

Advance timers by 4,999 ms and 1 ms, count `/position-audit/layers` fetches, and prove the second poll happens only at 5,000 ms.

Restore real timers in `afterEach`:

```typescript
vi.useRealTimers()
```

- [ ] **Step 3: Run the frontend test and verify the UI is missing**

Run:

```bash
cd frontend
npm test -- --run src/pages/position-audit.test.tsx
```

Expected: FAIL because health cards, stale handling, filtering, and five-second polling are not implemented.

- [ ] **Step 4: Add frontend types and health presentation helpers**

Define:

```typescript
type TriggerStatus = 'waiting_zone' | 'tracking_callback' | 'unavailable'
type TriggerHealth = {
  observed_at: string | null
  take_profit: {
    status: TriggerStatus
    zone_reached: boolean
    active_tier: number | null
    peak_profit_rate: string
    peak_price: string | null
    callback_trigger_price: string | null
  }
  replenishment: {
    status: TriggerStatus
    zone_reached: boolean
    next_layer: number
    extremum_price: string | null
    callback_trigger_price: string | null
  }
}
```

Add `trigger_health: TriggerHealth` to each side in `LayerRun`.

Use:

```typescript
const TRIGGER_STALE_MS = 15_000
const snapshotIsStale = (observedAt: string | null) => {
  if (!observedAt) return true
  const age = Date.now() - new Date(observedAt).getTime()
  return !Number.isFinite(age) || age > TRIGGER_STALE_MS
}
```

Render a `TriggerHealthCards` component above each side table. Treat `unavailable` and missing/incomplete price fields as unavailable; do not calculate substitute prices in the browser.

- [ ] **Step 5: Change cross-symbol copy and add the defensive self-filter**

Update:

```typescript
return `目标 ${item.target_contract} ${side} · 目标实时浮亏${item.target_layer_count}层 · 比例${share} · 聚合${item.target_quantity}张`
```

Filter before mapping:

```typescript
(run.cross_symbol_aggregates ?? [])
  .filter((aggregate) => aggregate.source_contract !== aggregate.target_contract)
  .map((aggregate) => /* existing card */)
```

Change the strategy-group editor help text to:

```text
目标只看全组实时浮亏层数最大的一侧；比例为该目标实时浮亏层数的 50% ÷ N，最低 1 张。
```

- [ ] **Step 6: Change polling and visible freshness copy**

Change `2_000` to `5_000` and update the banner to “上方逐层账本每 5 秒读取一次”. Do not change the event-history pagination behavior.

- [ ] **Step 7: Add compact responsive styles**

Add styles with existing design tokens:

```css
.trigger-health-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 10px; margin: 0 0 10px; }
.trigger-health-card { display: grid; gap: 4px; padding: 10px 12px; border: 1px solid #d7e5e2; border-radius: 10px; background: #f8fbfa; }
.trigger-health-card small { color: var(--muted); }
.trigger-health-card--stale { border-color: #e6b8ac; background: #fff5f2; }
.trigger-health-card--stale strong { color: #a44934; }
@media (max-width: 720px) { .trigger-health-grid { grid-template-columns: 1fr; } }
```

- [ ] **Step 8: Run frontend tests and build**

Run:

```bash
cd frontend
npm test -- --run src/pages/position-audit.test.tsx
npm run build
```

Expected: PASS with no TypeScript errors.

- [ ] **Step 9: Commit the frontend audit display**

```bash
git add frontend/src/pages/PositionAuditPage.tsx frontend/src/pages/StrategyGroupEditorPage.tsx frontend/src/styles/global.css frontend/src/pages/position-audit.test.tsx
git commit -m "feat: render position trigger health audit"
```

---

### Task 5: Full Regression, Spec Status, and Clean Handoff

**Files:**
- Modify: `docs/superpowers/specs/2026-08-27-position-audit-trigger-health-dynamic-cross-layers-design.md:1-10`

**Interfaces:**
- Consumes: all Task 1-4 commits.
- Produces: verified local implementation with explicit “not deployed” status.

- [ ] **Step 1: Run focused backend regression**

Run:

```bash
cd backend
python -m pytest tests/test_group_aggregation.py tests/test_group_aggregation_repository.py tests/test_group_cross_symbol_coordinator.py tests/test_cross_symbol_audit.py tests/test_position_audit_api.py tests/test_execution_worker_models.py tests/test_execution_live_runtime.py tests/test_execution_migrations.py -q
```

Expected: PASS.

- [ ] **Step 2: Run the complete backend suite**

Run:

```bash
cd backend
python -m pytest -q
```

Expected: PASS with zero failures and zero errors.

- [ ] **Step 3: Run the complete frontend suite and production build**

Run:

```bash
cd frontend
npm test -- --run
npm run build
```

Expected: PASS; Vite creates the production bundle without TypeScript errors.

- [ ] **Step 4: Run repository hygiene checks**

Run from the repository root:

```bash
git diff --check
git status --short
git log --oneline -6
```

Expected: no whitespace errors; only the design status update remains uncommitted before Step 5.

- [ ] **Step 5: Mark the design implemented locally and commit**

Change the design header to:

```markdown
**状态：** 已实施并通过本地验证，尚未部署

**实施状态：** 代码与自动化测试已完成；GitHub 推送和生产实盘部署尚未执行
```

Commit:

```bash
git add docs/superpowers/specs/2026-08-27-position-audit-trigger-health-dynamic-cross-layers-design.md
git commit -m "docs: record dynamic trigger audit implementation"
```

- [ ] **Step 6: Recheck the final worktree and report without deploying**

Run:

```bash
git status --short
git log --oneline -6
```

Expected: clean worktree and the Task 1-5 commits visible. Report test counts and commit IDs. State explicitly that the production server and GitHub remote were not changed.
