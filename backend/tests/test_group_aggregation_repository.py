from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
import hashlib

import pytest
from sqlalchemy import select

from app.models import (
    CrossSymbolAggregateGroup,
    CrossSymbolBatchAllocation,
    ExecutionCycleRuntime,
    ExecutionQuantityLock,
    GroupTargetSelection,
    SideCycle,
    StrategyGroup,
    VirtualBatch,
)
from app.services.execution_repository import ExecutionRepository
from app.services.group_aggregation_repository import (
    FrozenCrossSymbolAllocation,
    CrossSymbolTrackingPlan,
    GroupAggregationConflict,
    GroupAggregationRepository,
    GroupAggregationValidationError,
)
from app.services.cross_symbol_price_index import AggregateMetric
from tests.cross_symbol_fixtures import cross_symbol_context


def plan(ids: dict[str, int], *, source_batch: int | None = None, target_quantity="2"):
    source_batch_id = source_batch or ids["ETH_USDT:batch:2"]
    return CrossSymbolTrackingPlan(
        strategy_group_id=ids["group"],
        owner_symbol_id=ids["ETH_USDT:symbol"],
        source_run_id=ids["ETH_USDT:run"],
        source_cycle_id=ids["ETH_USDT:cycle"],
        source_batch_id=source_batch_id,
        source_contract="ETH_USDT",
        source_side="short",
        source_quantity=Decimal("2"),
        source_entry_price=(
            Decimal("101")
            if source_batch_id == ids["ETH_USDT:batch:1"]
            else Decimal("102")
        ),
        source_contract_multiplier=Decimal("0.01"),
        target_symbol_id=ids["BTC_USDT:symbol"],
        target_cycle_id=ids["BTC_USDT:cycle"],
        target_contract="BTC_USDT",
        target_side="long",
        target_loss_layers=2,
        target_active_layers=10,
        target_reference_version=1,
        target_reference_quantity=Decimal("20"),
        target_reference_price=Decimal("101"),
        target_contract_multiplier=Decimal("0.001"),
        selection_share=Decimal("0.25"),
        raw_target_quantity=Decimal(target_quantity),
        target_quantity=Decimal(target_quantity),
        config_version=1,
        selection_version=1,
    )


def publish_selection(
    repo: GroupAggregationRepository,
    ids: dict[str, int],
    *,
    contract: str,
    side: str,
    expected_version: int = 1,
    reference_version: int = 1,
    selection_seed: int = 0,
):
    material = f"{contract}:{side}"
    return repo.publish_candidate_snapshot(
        strategy_group_id=ids["group"],
        selected_symbol_id=ids[f"{contract}:symbol"],
        selected_contract=contract,
        selected_side=side,
        max_loss_layers=2,
        target_active_layers=10,
        candidate_digest=hashlib.sha256(material.encode("ascii")).hexdigest(),
        selection_seed=selection_seed,
        candidate_material=material,
        target_reference_version=reference_version,
        expected_version=expected_version,
    )


def test_rebuildable_metric_checkpoint_does_not_advance_safety_version(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids))

    written = repo.write_metric(
        AggregateMetric(
            group_id=group.id,
            group_version=group.version,
            source_pnl_usdt=Decimal("0.42"),
            target_pnl_usdt=Decimal("-0.004"),
            combined_pnl_usdt=Decimal("0.416"),
            source_notional_usdt=Decimal("2.04"),
            rate=Decimal("20.392156862745098039"),
            quote_sequence=17,
            active_tier=4,
            peak_profit_rate=Decimal("20.392156862745098039"),
            trigger_profit_rate=Decimal("18.352941176470588235"),
        )
    )

    persisted = repo.group(group.id)
    assert written is True
    assert persisted.version == group.version
    assert persisted.current_profit_rate == Decimal("20.392156862745098039")
    assert persisted.active_tier == 4


def test_runtime_restart_resets_persisted_trailing_trackers(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    aggregation = GroupAggregationRepository(database)
    tracked = aggregation.upsert_tracking_group(plan(ids))
    tracked, fired = aggregation.advance_tracking_metrics(
        tracked.id,
        expected_version=tracked.version,
        source_pnl_usdt=Decimal("0.04"),
        target_pnl_usdt=Decimal("0"),
        combined_pnl_usdt=Decimal("0.04"),
        current_profit_rate=Decimal("2"),
    )
    assert fired is False
    with database.session() as session:
        strategy_group = session.get(StrategyGroup, ids["group"])
        original_group_version = strategy_group.version
        for cycle in session.scalars(select(SideCycle)).all():
            cycle.armed = True
            cycle.extremum_price = Decimal("90")
            cycle.peak_profit_rate = Decimal("2")
            cycle.active_tier = 1
            runtime = session.scalar(
                select(ExecutionCycleRuntime).where(
                    ExecutionCycleRuntime.side_cycle_id == cycle.id
                )
            )
            runtime.replenishment_armed = True
            runtime.replenishment_target_price = Decimal("90.9")
            runtime.active_tier_snapshot = 1
            runtime.take_profit_target_price = Decimal("101.7")
            runtime.take_profit_peak_price = Decimal("102")
        session.commit()

    reset_count = ExecutionRepository(database).reset_group_trailing_trackers(
        ids["group"]
    )

    assert reset_count >= 3
    with database.session() as session:
        assert session.get(StrategyGroup, ids["group"]).version == original_group_version
        for cycle in session.scalars(select(SideCycle)).all():
            assert cycle.armed is False
            assert cycle.extremum_price is None
            assert cycle.peak_profit_rate == Decimal("0")
            assert cycle.active_tier is None
        for runtime in session.scalars(select(ExecutionCycleRuntime)).all():
            assert runtime.replenishment_armed is False
            assert runtime.replenishment_target_price is None
            assert runtime.active_tier_snapshot is None
            assert runtime.take_profit_target_price is None
            assert runtime.take_profit_peak_price is None
        group = session.get(CrossSymbolAggregateGroup, tracked.id)
        assert group.status == "tracking"
        assert group.active_tier is None
        assert group.peak_profit_rate == Decimal("0")
        assert group.trigger_profit_rate is None


def test_stale_metric_checkpoint_is_ignored_after_freeze(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids))
    repo.freeze_and_lock(group.id, expected_version=group.version)

    assert (
        repo.write_metric(
            AggregateMetric(
                group_id=group.id,
                group_version=group.version,
                source_pnl_usdt=Decimal("1"),
                target_pnl_usdt=Decimal("1"),
                combined_pnl_usdt=Decimal("2"),
                source_notional_usdt=Decimal("2.02"),
                rate=Decimal("99"),
            )
        )
        is False
    )


def test_tracking_group_does_not_lock_target_but_freeze_does(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)

    group = repo.upsert_tracking_group(plan(ids))
    assert repo.target_locked_quantity(ids["BTC_USDT:cycle"]) == Decimal("0")

    frozen = repo.freeze_and_lock(group.id, expected_version=group.version)
    assert frozen.status == "prepared"
    assert repo.target_locked_quantity(ids["BTC_USDT:cycle"]) == Decimal("2")
    with database.session() as session:
        locks = list(
            session.scalars(
                select(ExecutionQuantityLock).where(
                    ExecutionQuantityLock.aggregate_group_id == group.id
                )
            )
        )
    assert {(item.role, item.quantity) for item in locks} == {
        ("source", Decimal("2")),
        ("target", Decimal("2")),
    }


def test_shadow_tracking_cannot_freeze_before_group_is_running(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    with database.session() as session:
        session.get(StrategyGroup, ids["group"]).status = "start_requested"
        session.commit()
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids))

    with pytest.raises(GroupAggregationConflict, match="not executable"):
        repo.freeze_and_lock(group.id, expected_version=group.version)

    assert repo.group(group.id).status == "tracking"
    assert repo.target_locked_quantity(ids["BTC_USDT:cycle"]) == Decimal("0")


def test_freeze_rejects_stale_authoritative_group_config(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids))
    with database.session() as session:
        strategy_group = session.get(StrategyGroup, ids["group"])
        strategy_group.config_version += 1
        session.commit()

    with pytest.raises(GroupAggregationConflict, match="config version"):
        repo.freeze_and_lock(group.id, expected_version=group.version)

    assert repo.group(group.id).status == "tracking"
    assert repo.target_locked_quantity(ids["BTC_USDT:cycle"]) == Decimal("0")


def test_freeze_rejects_missing_authoritative_target_selection(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids))
    with database.session() as session:
        selection = session.scalar(
            select(GroupTargetSelection).where(
                GroupTargetSelection.strategy_group_id == ids["group"]
            )
        )
        session.delete(selection)
        session.commit()

    assert not repo.tracking_plan_is_current(
        group.id, expected_version=group.version
    )
    with pytest.raises(GroupAggregationConflict, match="selection"):
        repo.freeze_and_lock(group.id, expected_version=group.version)

    assert repo.group(group.id).status == "tracking"
    assert repo.target_locked_quantity(ids["BTC_USDT:cycle"]) == Decimal("0")


def test_target_selection_snapshot_is_versioned_and_stable(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    material = "AAA_USDT:long|BTC_USDT:long"
    digest = hashlib.sha256(material.encode("ascii")).hexdigest()

    first = repo.publish_candidate_snapshot(
        strategy_group_id=ids["group"],
        selected_symbol_id=ids["BTC_USDT:symbol"],
        selected_contract="BTC_USDT",
        selected_side="long",
        max_loss_layers=2,
        target_active_layers=10,
        candidate_digest=digest,
        selection_seed=1,
        candidate_material=material,
        target_reference_version=1,
        expected_version=1,
    )
    second = repo.publish_candidate_snapshot(
        strategy_group_id=ids["group"],
        selected_symbol_id=ids["BTC_USDT:symbol"],
        selected_contract="BTC_USDT",
        selected_side="long",
        max_loss_layers=3,
        target_active_layers=10,
        candidate_digest=digest,
        selection_seed=1,
        candidate_material=material,
        target_reference_version=1,
        expected_version=first.version,
    )

    assert second.version == first.version + 1
    assert second.max_loss_layers == 3
    assert second.selection_seed == 1
    restored = repo.target_selection(ids["group"])
    assert restored is not None
    assert restored.selected_contract == "BTC_USDT"
    assert restored.selection_seed == 1
    assert restored.candidate_digest == digest


def test_legacy_target_selection_repair_freezes_selected_identity(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    with database.session() as session:
        selection = session.scalar(
            select(GroupTargetSelection).where(
                GroupTargetSelection.strategy_group_id == ids["group"]
            )
        )
        selection.candidate_material = None
        selection.candidate_digest = "f" * 64
        selection.selection_seed = 41
        before_version = selection.version
        session.commit()

    repaired = repo.repair_legacy_target_selection(ids["group"])

    assert repaired is not None
    assert repaired.selected_contract == "BTC_USDT"
    assert repaired.selected_side == "long"
    assert repaired.selection_seed == 0
    assert repaired.candidate_material == "BTC_USDT:long"
    assert repaired.candidate_digest == hashlib.sha256(
        b"BTC_USDT:long"
    ).hexdigest()
    assert repaired.version == before_version + 1
    assert repo.repair_legacy_target_selection(ids["group"]).version == repaired.version


@pytest.mark.parametrize("selection_seed", (-1, 2_147_483_648, True))
def test_target_selection_seed_is_db_safe_and_bounded(tmp_path, selection_seed) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)

    with pytest.raises(GroupAggregationValidationError, match="selection"):
        repo.publish_candidate_snapshot(
            strategy_group_id=ids["group"],
            selected_symbol_id=ids["BTC_USDT:symbol"],
            selected_contract="BTC_USDT",
            selected_side="long",
            max_loss_layers=2,
            target_active_layers=10,
            candidate_digest="a" * 64,
            selection_seed=selection_seed,
            candidate_material="BTC_USDT:long",
            target_reference_version=1,
            expected_version=1,
        )


def test_tracking_metrics_persist_peak_tier_and_drawdown_trigger(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids))

    advanced, should_fire = repo.advance_tracking_metrics(
        group.id,
        expected_version=group.version,
        source_pnl_usdt=Decimal("0.05"),
        target_pnl_usdt=Decimal("-0.01"),
        combined_pnl_usdt=Decimal("0.04"),
        current_profit_rate=Decimal("2"),
    )
    assert not should_fire
    assert advanced.active_tier == 1
    assert advanced.peak_profit_rate == Decimal("2")
    assert advanced.trigger_profit_rate == Decimal("1.7")

    triggered, should_fire = repo.advance_tracking_metrics(
        group.id,
        expected_version=advanced.version,
        source_pnl_usdt=Decimal("0.04"),
        target_pnl_usdt=Decimal("-0.008"),
        combined_pnl_usdt=Decimal("0.032"),
        current_profit_rate=Decimal("1.6"),
    )
    assert should_fire
    assert triggered.peak_profit_rate == Decimal("2")


def test_active_target_lock_rejects_oversubscription(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    first = repo.upsert_tracking_group(plan(ids))
    repo.freeze_and_lock(first.id, expected_version=first.version)

    second = repo.upsert_tracking_group(
        plan(ids, source_batch=ids["ETH_USDT:batch:1"], target_quantity="2")
    )
    with pytest.raises(GroupAggregationConflict, match="quantity"):
        repo.freeze_and_lock(second.id, expected_version=second.version)


def test_target_lock_blocks_overlapping_source_reservation(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    selection = publish_selection(
        repo, ids, contract="ETH_USDT", side="short"
    )
    reverse = replace(
        plan(ids),
        owner_symbol_id=ids["BTC_USDT:symbol"],
        source_run_id=ids["BTC_USDT:run"],
        source_cycle_id=ids["BTC_USDT:cycle"],
        source_batch_id=ids["BTC_USDT:batch:2"],
        source_contract="BTC_USDT",
        source_side="long",
        source_entry_price=Decimal("102"),
        source_contract_multiplier=Decimal("0.001"),
        target_symbol_id=ids["ETH_USDT:symbol"],
        target_cycle_id=ids["ETH_USDT:cycle"],
        target_contract="ETH_USDT",
        target_side="short",
        target_reference_quantity=Decimal("2"),
        target_contract_multiplier=Decimal("0.01"),
        selection_version=selection.version,
    )
    first = repo.upsert_tracking_group(reverse)
    repo.freeze_and_lock(first.id, expected_version=first.version)

    selection = publish_selection(
        repo,
        ids,
        contract="BTC_USDT",
        side="long",
        expected_version=selection.version,
    )
    overlapping = repo.upsert_tracking_group(
        replace(
            plan(ids, source_batch=ids["ETH_USDT:batch:1"]),
            selection_version=selection.version,
        )
    )
    with pytest.raises(GroupAggregationConflict, match="source quantity"):
        repo.freeze_and_lock(overlapping.id, expected_version=overlapping.version)


def test_target_allocation_skips_quantity_reserved_by_source_batch(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    source = replace(
        plan(ids, source_batch=ids["ETH_USDT:batch:1"]),
        source_quantity=Decimal("1"),
        raw_target_quantity=Decimal("1"),
        target_quantity=Decimal("1"),
    )
    first = repo.upsert_tracking_group(source)
    first = repo.freeze_and_lock(first.id, expected_version=first.version)

    selection = publish_selection(
        repo, ids, contract="ETH_USDT", side="short"
    )
    reverse = replace(
        plan(ids),
        owner_symbol_id=ids["BTC_USDT:symbol"],
        source_run_id=ids["BTC_USDT:run"],
        source_cycle_id=ids["BTC_USDT:cycle"],
        source_batch_id=ids["BTC_USDT:batch:2"],
        source_contract="BTC_USDT",
        source_side="long",
        source_quantity=Decimal("1"),
        source_entry_price=Decimal("102"),
        source_contract_multiplier=Decimal("0.001"),
        target_symbol_id=ids["ETH_USDT:symbol"],
        target_cycle_id=ids["ETH_USDT:cycle"],
        target_contract="ETH_USDT",
        target_side="short",
        target_reference_quantity=Decimal("2"),
        target_contract_multiplier=Decimal("0.01"),
        selection_version=selection.version,
    )
    second = repo.upsert_tracking_group(reverse)
    second = repo.freeze_and_lock(second.id, expected_version=second.version)

    target_leg = repo.leg(second.id, "target")
    repo.apply_leg_fill(
        target_leg.id,
        fill_id="target-before-source",
        quantity=Decimal("2"),
        price=Decimal("99"),
    )
    source_leg = repo.leg(first.id, "source")
    repo.apply_leg_fill(
        source_leg.id,
        fill_id="source-after-target",
        quantity=Decimal("1"),
        price=Decimal("99"),
    )

    with database.session() as session:
        first_batch = session.get(VirtualBatch, ids["ETH_USDT:batch:1"])
        second_batch = session.get(VirtualBatch, ids["ETH_USDT:batch:2"])
        assert first_batch.remaining_quantity == Decimal("0")
        assert second_batch.remaining_quantity == Decimal("1")


def test_target_fill_allocates_oldest_first_and_replay_is_idempotent(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids))
    group = repo.freeze_and_lock(group.id, expected_version=group.version)
    target_leg = repo.leg(group.id, "target")

    repo.apply_leg_fill(
        target_leg.id,
        fill_id="target-fill-1",
        quantity=Decimal("2"),
        price=Decimal("68000"),
    )
    repo.apply_leg_fill(
        target_leg.id,
        fill_id="target-fill-1",
        quantity=Decimal("2"),
        price=Decimal("68000"),
    )

    with database.session() as session:
        first = session.get(VirtualBatch, ids["BTC_USDT:batch:1"])
        second = session.get(VirtualBatch, ids["BTC_USDT:batch:2"])
        assert first.remaining_quantity == Decimal("0")
        assert second.remaining_quantity == Decimal("1")
    assert repo.leg(group.id, "target").filled_quantity == Decimal("2")


def test_legacy_partial_fills_extend_their_allocation_plan_for_retry(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids))
    group = repo.freeze_and_lock(group.id, expected_version=group.version)
    source_leg = repo.leg(group.id, "source")

    repo.apply_leg_fill(
        source_leg.id,
        fill_id="source-partial-1",
        quantity=Decimal("1"),
        price=Decimal("99"),
    )
    repo.apply_leg_fill(
        source_leg.id,
        fill_id="source-partial-2",
        quantity=Decimal("1"),
        price=Decimal("100"),
    )

    with database.session() as session:
        allocation = session.scalar(
            select(CrossSymbolBatchAllocation).where(
                CrossSymbolBatchAllocation.leg_id == source_leg.id,
                CrossSymbolBatchAllocation.batch_id == ids["ETH_USDT:batch:2"],
            )
        )
        assert allocation.planned_quantity == Decimal("2")
        assert allocation.applied_quantity == Decimal("2")


def test_target_fill_advances_a_prepared_allocation_without_growing_its_plan(
    tmp_path,
) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids))
    group = repo.freeze_and_lock(group.id, expected_version=group.version)
    target_leg = repo.leg(group.id, "target")
    with database.session() as session:
        session.add(
            CrossSymbolBatchAllocation(
                aggregate_group_id=group.id,
                leg_id=target_leg.id,
                batch_id=ids["BTC_USDT:batch:1"],
                planned_quantity=Decimal("2"),
                applied_quantity=Decimal("0"),
            )
        )
        session.commit()

    repo.apply_leg_fill(
        target_leg.id,
        fill_id="target-prepared-fill",
        quantity=Decimal("1"),
        price=Decimal("68000"),
    )

    with database.session() as session:
        allocation = session.scalar(
            select(CrossSymbolBatchAllocation).where(
                CrossSymbolBatchAllocation.leg_id == target_leg.id,
                CrossSymbolBatchAllocation.batch_id == ids["BTC_USDT:batch:1"],
            )
        )
        assert allocation.planned_quantity == Decimal("2")
        assert allocation.applied_quantity == Decimal("1")


def test_rust_fill_consumes_only_frozen_allocation_ids_and_replay_emits_no_receipt(
    tmp_path,
) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids, target_quantity="1"))
    group = repo.freeze_and_lock(group.id, expected_version=group.version)
    target_leg = repo.leg(group.id, "target")
    with database.session() as session:
        first_before = session.get(
            VirtualBatch, ids["BTC_USDT:batch:1"]
        ).remaining_quantity
        second_before = session.get(
            VirtualBatch, ids["BTC_USDT:batch:2"]
        ).remaining_quantity
        frozen = CrossSymbolBatchAllocation(
            aggregate_group_id=group.id,
            leg_id=target_leg.id,
            batch_id=ids["BTC_USDT:batch:2"],
            planned_quantity=Decimal("1"),
            applied_quantity=Decimal("0"),
        )
        session.add(frozen)
        session.commit()
        frozen_id = frozen.id

    demand = FrozenCrossSymbolAllocation(
        allocation_id=frozen_id,
        batch_id=ids["BTC_USDT:batch:2"],
        planned_quantity=Decimal("1"),
        applied_quantity=Decimal("0"),
    )
    receipt = repo.apply_prepared_leg_fill(
        target_leg.id,
        fill_id="rust-target-fill",
        quantity=Decimal("1"),
        price=Decimal("68000"),
        allocations=(demand,),
        expected_group_version=group.version,
    )
    replay = repo.apply_prepared_leg_fill(
        target_leg.id,
        fill_id="rust-target-fill",
        quantity=Decimal("1"),
        price=Decimal("68000"),
        allocations=(demand,),
        expected_group_version=group.version,
    )

    assert receipt is not None
    assert replay is None
    assert receipt.allocation_fills[0].allocation_id == frozen_id
    with database.session() as session:
        assert (
            session.get(VirtualBatch, ids["BTC_USDT:batch:1"]).remaining_quantity
            == first_before
        )
        assert (
            session.get(VirtualBatch, ids["BTC_USDT:batch:2"]).remaining_quantity
            == second_before - Decimal("1")
        )
        allocations = list(
            session.scalars(
                select(CrossSymbolBatchAllocation).where(
                    CrossSymbolBatchAllocation.leg_id == target_leg.id
                )
            )
        )
        assert [item.id for item in allocations] == [frozen_id]


def test_rust_fill_rolls_back_when_frozen_batch_inventory_changed(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids, target_quantity="1"))
    group = repo.freeze_and_lock(group.id, expected_version=group.version)
    target_leg = repo.leg(group.id, "target")
    with database.session() as session:
        frozen = CrossSymbolBatchAllocation(
            aggregate_group_id=group.id,
            leg_id=target_leg.id,
            batch_id=ids["BTC_USDT:batch:2"],
            planned_quantity=Decimal("1"),
            applied_quantity=Decimal("0"),
        )
        session.add(frozen)
        session.flush()
        frozen_id = frozen.id
        session.get(
            VirtualBatch, ids["BTC_USDT:batch:2"]
        ).remaining_quantity = Decimal("0")
        session.commit()

    with pytest.raises(GroupAggregationConflict, match="frozen allocation"):
        repo.apply_prepared_leg_fill(
            target_leg.id,
            fill_id="rust-stale-batch",
            quantity=Decimal("1"),
            price=Decimal("68000"),
            allocations=(
                FrozenCrossSymbolAllocation(
                    allocation_id=frozen_id,
                    batch_id=ids["BTC_USDT:batch:2"],
                    planned_quantity=Decimal("1"),
                    applied_quantity=Decimal("0"),
                ),
            ),
            expected_group_version=group.version,
        )

    assert repo.leg(group.id, "target").filled_quantity == Decimal("0")


def test_rust_partial_fills_continue_over_the_same_ordered_frozen_plan(
    tmp_path,
) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids, target_quantity="2"))
    group = repo.freeze_and_lock(group.id, expected_version=group.version)
    target_leg = repo.leg(group.id, "target")
    with database.session() as session:
        rows = (
            CrossSymbolBatchAllocation(
                aggregate_group_id=group.id,
                leg_id=target_leg.id,
                batch_id=ids["BTC_USDT:batch:1"],
                planned_quantity=Decimal("1"),
                applied_quantity=Decimal("0"),
            ),
            CrossSymbolBatchAllocation(
                aggregate_group_id=group.id,
                leg_id=target_leg.id,
                batch_id=ids["BTC_USDT:batch:2"],
                planned_quantity=Decimal("1"),
                applied_quantity=Decimal("0"),
            ),
        )
        session.add_all(rows)
        session.commit()
        demands = tuple(
            FrozenCrossSymbolAllocation(
                allocation_id=row.id,
                batch_id=row.batch_id,
                planned_quantity=row.planned_quantity,
                applied_quantity=Decimal("0"),
            )
            for row in rows
        )

    first = repo.apply_prepared_leg_fill(
        target_leg.id,
        fill_id="rust-partial-1",
        quantity=Decimal("1.5"),
        price=Decimal("68000"),
        allocations=demands,
        expected_group_version=group.version,
    )
    second = repo.apply_prepared_leg_fill(
        target_leg.id,
        fill_id="rust-partial-2",
        quantity=Decimal("0.5"),
        price=Decimal("68100"),
        allocations=demands,
        expected_group_version=group.version,
    )

    assert first is not None and second is not None
    assert [item.applied_quantity_after for item in first.allocation_fills] == [
        Decimal("1"),
        Decimal("0.5"),
    ]
    assert [item.applied_quantity_before for item in second.allocation_fills] == [
        Decimal("0.5")
    ]
    assert [item.applied_quantity_after for item in second.allocation_fills] == [
        Decimal("1")
    ]
    assert second.filled_quantity_after == Decimal("2")


def test_rust_two_legs_with_one_frozen_root_advance_in_the_shared_namespace(
    tmp_path,
) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids, target_quantity="2"))
    group = repo.freeze_and_lock(group.id, expected_version=group.version)
    source_leg = repo.leg(group.id, "source")
    target_leg = repo.leg(group.id, "target")
    with database.session() as session:
        rows = (
            CrossSymbolBatchAllocation(
                aggregate_group_id=group.id,
                leg_id=source_leg.id,
                batch_id=ids["ETH_USDT:batch:2"],
                planned_quantity=Decimal("2"),
                applied_quantity=Decimal("0"),
            ),
            CrossSymbolBatchAllocation(
                aggregate_group_id=group.id,
                leg_id=target_leg.id,
                batch_id=ids["BTC_USDT:batch:1"],
                planned_quantity=Decimal("1"),
                applied_quantity=Decimal("0"),
            ),
            CrossSymbolBatchAllocation(
                aggregate_group_id=group.id,
                leg_id=target_leg.id,
                batch_id=ids["BTC_USDT:batch:2"],
                planned_quantity=Decimal("1"),
                applied_quantity=Decimal("0"),
            ),
        )
        session.add_all(rows)
        session.commit()
        source_demand = FrozenCrossSymbolAllocation(
            allocation_id=rows[0].id,
            batch_id=rows[0].batch_id,
            planned_quantity=rows[0].planned_quantity,
            applied_quantity=rows[0].applied_quantity,
        )
        target_demands = tuple(
            FrozenCrossSymbolAllocation(
                allocation_id=row.id,
                batch_id=row.batch_id,
                planned_quantity=row.planned_quantity,
                applied_quantity=row.applied_quantity,
            )
            for row in rows[1:]
        )

    namespace = "market-engine:gen-1:group-root-1"
    source = repo.apply_prepared_leg_fill(
        source_leg.id,
        fill_id="source-terminal",
        quantity=Decimal("2"),
        price=Decimal("102"),
        allocations=(source_demand,),
        expected_group_version=group.version,
        source_namespace=namespace,
    )
    target = repo.apply_prepared_leg_fill(
        target_leg.id,
        fill_id="target-terminal",
        quantity=Decimal("2"),
        price=Decimal("101"),
        allocations=target_demands,
        expected_group_version=group.version,
        source_namespace=namespace,
    )

    assert source is not None and source.terminal is False
    assert target is not None and target.terminal is True
    assert target.group_version_before == source.group_version_after_fill
    with database.session() as session:
        assert session.get(CrossSymbolAggregateGroup, group.id).status == "completed"


def test_rust_partial_fill_average_uses_snapshot_half_even_decimal_semantics(
    tmp_path,
) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids, target_quantity="2"))
    group = repo.freeze_and_lock(group.id, expected_version=group.version)
    target_leg = repo.leg(group.id, "target")
    with database.session() as session:
        rows = (
            CrossSymbolBatchAllocation(
                aggregate_group_id=group.id,
                leg_id=target_leg.id,
                batch_id=ids["BTC_USDT:batch:1"],
                planned_quantity=Decimal("1"),
                applied_quantity=Decimal("0"),
            ),
            CrossSymbolBatchAllocation(
                aggregate_group_id=group.id,
                leg_id=target_leg.id,
                batch_id=ids["BTC_USDT:batch:2"],
                planned_quantity=Decimal("1"),
                applied_quantity=Decimal("0"),
            ),
        )
        session.add_all(rows)
        session.commit()
        demands = tuple(
            FrozenCrossSymbolAllocation(
                allocation_id=row.id,
                batch_id=row.batch_id,
                planned_quantity=row.planned_quantity,
                applied_quantity=row.applied_quantity,
            )
            for row in rows
        )

    repo.apply_prepared_leg_fill(
        target_leg.id,
        fill_id="half-even-1",
        quantity=Decimal("1"),
        price=Decimal("0.000000000000000002"),
        allocations=demands,
        expected_group_version=group.version,
    )
    repo.apply_prepared_leg_fill(
        target_leg.id,
        fill_id="half-even-2",
        quantity=Decimal("1"),
        price=Decimal("0.000000000000000003"),
        allocations=demands,
        expected_group_version=group.version,
    )

    assert repo.leg(group.id, "target").average_fill_price == Decimal(
        "0.000000000000000002"
    )


def test_target_fill_can_deplete_the_newest_final_layer_exactly(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids, target_quantity="3"))
    group = repo.freeze_and_lock(group.id, expected_version=group.version)
    target_leg = repo.leg(group.id, "target")

    repo.apply_leg_fill(
        target_leg.id,
        fill_id="target-fill-final-layer",
        quantity=Decimal("3"),
        price=Decimal("68000"),
    )

    with database.session() as session:
        assert session.get(VirtualBatch, ids["BTC_USDT:batch:1"]).remaining_quantity == Decimal("0")
        assert session.get(VirtualBatch, ids["BTC_USDT:batch:2"]).remaining_quantity == Decimal("0")


def test_freeze_rejects_target_quantity_above_total_active_inventory(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids, target_quantity="4"))

    with pytest.raises(GroupAggregationConflict, match="target quantity"):
        repo.freeze_and_lock(group.id, expected_version=group.version)


def test_cross_symbol_repository_rejects_same_contract_tracking_plan(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    selection = publish_selection(
        repo, ids, contract="ETH_USDT", side="short"
    )
    with pytest.raises(GroupAggregationValidationError, match="same-symbol fallback"):
        replace(
            plan(ids),
            target_symbol_id=ids["ETH_USDT:symbol"],
            target_cycle_id=ids["ETH_USDT:cycle"],
            target_contract="ETH_USDT",
            target_side="short",
            target_reference_quantity=Decimal("2"),
            target_reference_price=Decimal("101"),
            target_contract_multiplier=Decimal("0.01"),
            raw_target_quantity=Decimal("2"),
            target_quantity=Decimal("2"),
            selection_version=selection.version,
        )


def test_reference_version_change_blocks_prepare_and_prepared_group_cannot_retarget(
    tmp_path,
) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    tracking = repo.upsert_tracking_group(plan(ids))
    with database.session() as session:
        runtime = session.scalar(
            select(ExecutionCycleRuntime).where(
                ExecutionCycleRuntime.side_cycle_id == ids["BTC_USDT:cycle"]
            )
        )
        runtime.rolling_base_reference_version = 2
        session.commit()

    with pytest.raises(GroupAggregationConflict, match="reference version"):
        repo.freeze_and_lock(tracking.id, expected_version=tracking.version)

    selection = publish_selection(
        repo,
        ids,
        contract="BTC_USDT",
        side="long",
        reference_version=2,
    )
    reset = repo.upsert_tracking_group(
        replace(plan(ids), selection_version=selection.version),
        expected_version=tracking.version,
        reset_reference_version=2,
    )
    frozen = repo.freeze_and_lock(reset.id, expected_version=reset.version)
    with pytest.raises(GroupAggregationConflict, match="frozen"):
        repo.upsert_tracking_group(
            plan(ids, target_quantity="1"), expected_version=frozen.version
        )


def test_lock_releases_only_after_both_leg_quantities_are_confirmed(tmp_path) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids))
    group = repo.freeze_and_lock(group.id, expected_version=group.version)
    source_leg = repo.leg(group.id, "source")
    target_leg = repo.leg(group.id, "target")

    repo.apply_leg_fill(
        source_leg.id,
        fill_id="source-fill",
        quantity=Decimal("2"),
        price=Decimal("99"),
    )
    with pytest.raises(GroupAggregationConflict, match="both legs"):
        repo.complete_group(group.id)
    assert repo.target_locked_quantity(ids["BTC_USDT:cycle"]) == Decimal("2")

    repo.apply_leg_fill(
        target_leg.id,
        fill_id="target-fill",
        quantity=Decimal("2"),
        price=Decimal("99"),
    )
    completed = repo.complete_group(group.id)
    assert completed.status == "completed"
    assert repo.target_locked_quantity(ids["BTC_USDT:cycle"]) == Decimal("0")


def test_gate_order_and_trade_identity_cannot_bind_to_two_aggregate_legs(
    tmp_path,
) -> None:
    database, ids = cross_symbol_context(tmp_path)
    repo = GroupAggregationRepository(database)
    group = repo.upsert_tracking_group(plan(ids))
    group = repo.freeze_and_lock(group.id, expected_version=group.version)
    source = repo.leg(group.id, "source")
    target = repo.leg(group.id, "target")
    repo.mark_leg_submission(source.id, status="submitted", gate_order_id="777")
    with pytest.raises(GroupAggregationConflict):
        repo.mark_leg_submission(target.id, status="submitted", gate_order_id="777")

    repo.apply_leg_fill(
        source.id,
        source_namespace="live:account:usdt",
        fill_id="trade-777",
        quantity=Decimal("1"),
        price=Decimal("99"),
    )
    with pytest.raises(GroupAggregationConflict, match="identity"):
        repo.apply_leg_fill(
            target.id,
            source_namespace="live:account:usdt",
            fill_id="trade-777",
            quantity=Decimal("1"),
            price=Decimal("99"),
        )
