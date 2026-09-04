import json
from decimal import ROUND_CEILING, Decimal

from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from app.api.dependencies import get_current_session, get_db_session, require_csrf
from app.models import (
    ApiConnection,
    ContractCache,
    CrossAggregateGroup,
    ExecutionRunRuntime,
    ExecutionIntent,
    ManagedOrder,
    ReplenishmentRuleModel,
    StrategyConfig,
    StrategyGroupSymbol,
    StrategyRun,
    TakeProfitTierModel,
    UserSession,
)
from app.schemas.strategies import (
    CrossFirstOrderAggregateUpdate,
    CrossFirstOrderAggregateUpdateResponse,
    LiveBaseMarginUpdate,
    PreviewRow,
    StrategyCreate,
    StrategyCommandResponse,
    StrategyPreviewResponse,
    StrategyResponse,
    StrategyUpdate,
)
from app.domain.execution.pricing import contracts_for_margin
from app.services.audit import add_audit_log
from app.services.strategies import (
    attach_default_rules,
    preview_strategy,
    replace_replenishment_rules,
    replace_take_profit_tiers,
    validate_strategy,
)
from app.services.execution_authority import (
    ExecutionAuthorityDenied,
    build_execution_authority,
)


router = APIRouter(prefix="/strategies", tags=["strategy configuration"])
_ACTIVE_RUN_STATUSES = ("starting", "running", "paused", "reconciling", "error")


def _strategy(db: Session, strategy_id: int, *, for_update: bool = True) -> StrategyConfig:
    item = db.scalar(
        select(StrategyConfig)
        .options(
            selectinload(StrategyConfig.replenishment_rules),
            selectinload(StrategyConfig.take_profit_tiers),
        )
        .where(StrategyConfig.id == strategy_id)
    )
    if item is None:
        raise HTTPException(status_code=404, detail="策略不存在")
    if for_update and db.scalar(select(StrategyGroupSymbol.id).where(StrategyGroupSymbol.strategy_id == strategy_id).limit(1)) is not None:
        raise HTTPException(status_code=409, detail="策略组成员必须通过策略组管理，不能使用旧版单币种操作")
    return item


@router.get("", response_model=list[StrategyResponse])
def list_strategies(
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> list[StrategyConfig]:
    return list(
        db.scalars(
            select(StrategyConfig)
            .options(
                selectinload(StrategyConfig.replenishment_rules),
                selectinload(StrategyConfig.take_profit_tiers),
            )
            .order_by(StrategyConfig.created_at.desc())
        )
    )


@router.post("", response_model=StrategyResponse, status_code=status.HTTP_201_CREATED)
def create_strategy(
    payload: StrategyCreate,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> StrategyConfig:
    if db.get(ApiConnection, payload.api_connection_id) is None:
        raise HTTPException(status_code=422, detail="API 连接不存在")
    strategy = StrategyConfig(
        name=payload.name,
        api_connection_id=payload.api_connection_id,
        symbol=payload.symbol.upper(),
        cycle_mode=payload.cycle_mode,
        leverage=payload.leverage,
        base_margin_usdt=payload.base_margin_usdt,
        opening_double_enabled=payload.opening_double_enabled,
        cross_first_order_aggregate_enabled=(
            payload.cross_first_order_aggregate_enabled
        ),
        max_layers=payload.max_layers,
        risk_warning_layer=payload.risk_warning_layer,
    )
    attach_default_rules(strategy)
    if payload.replenishment_rules is not None:
        replace_replenishment_rules(strategy, payload.replenishment_rules)
    if payload.take_profit_tiers is not None:
        replace_take_profit_tiers(strategy, payload.take_profit_tiers)
    db.add(strategy)
    db.flush()
    add_audit_log(
        db,
        event_type="strategy.create",
        result="success",
        actor_user_id=current.user_id,
        resource_type="strategy",
        resource_id=strategy.id,
        detail={"name": strategy.name, "symbol": strategy.symbol},
    )
    db.commit()
    return _strategy(db, strategy.id)


@router.get("/{strategy_id}", response_model=StrategyResponse)
def get_strategy(
    strategy_id: int,
    _current: UserSession = Depends(get_current_session),
    db: Session = Depends(get_db_session),
) -> StrategyConfig:
    return _strategy(db, strategy_id, for_update=False)


@router.patch("/{strategy_id}", response_model=StrategyResponse)
def update_strategy(
    strategy_id: int,
    payload: StrategyUpdate,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> StrategyConfig:
    strategy = _strategy(db, strategy_id)
    if db.scalar(
        select(StrategyGroupSymbol.id)
        .where(StrategyGroupSymbol.strategy_id == strategy.id)
        .limit(1)
    ) is not None:
        raise HTTPException(
            status_code=409,
            detail="策略组成员必须通过策略组接口修改",
        )
    if db.scalar(
        select(StrategyRun.id)
        .where(
            StrategyRun.strategy_id == strategy.id,
            StrategyRun.status.in_(_ACTIVE_RUN_STATUSES),
        )
        .limit(1)
    ) is not None:
        raise HTTPException(status_code=409, detail="运行中的策略不可修改，请先一键平仓")
    scalar_fields = {
        "name",
        "api_connection_id",
        "symbol",
        "settle",
        "cycle_mode",
        "leverage",
        "base_margin_usdt",
        "opening_double_enabled",
        "cross_first_order_aggregate_enabled",
        "max_layers",
        "risk_warning_layer",
    }
    changes = payload.model_dump(exclude_unset=True)
    execution_identity_fields = {"api_connection_id", "symbol", "settle"}
    if execution_identity_fields.intersection(changes) and db.scalar(
        select(StrategyRun.id)
        .where(StrategyRun.strategy_id == strategy.id)
        .limit(1)
    ) is not None:
        raise HTTPException(
            status_code=409,
            detail="策略已有执行记录，连接、结算币种和合约不可修改",
        )
    for field in scalar_fields:
        if field in changes:
            value = changes[field]
            if field == "symbol":
                value = value.upper()
            setattr(strategy, field, value)
    if payload.replenishment_rules is not None:
        replace_replenishment_rules(strategy, payload.replenishment_rules)
    if payload.take_profit_tiers is not None:
        replace_take_profit_tiers(strategy, payload.take_profit_tiers)
    strategy.status = "draft"
    add_audit_log(
        db,
        event_type="strategy.update",
        result="success",
        actor_user_id=current.user_id,
        resource_type="strategy",
        resource_id=strategy.id,
        detail={"fields": sorted(changes)},
    )
    db.commit()
    return _strategy(db, strategy.id)


@router.post("/{strategy_id}/validate", response_model=StrategyResponse)
def validate_strategy_route(
    strategy_id: int,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> StrategyConfig:
    strategy = _strategy(db, strategy_id)
    errors = validate_strategy(db, strategy)
    if errors:
        add_audit_log(
            db,
            event_type="strategy.validate",
            result="failed",
            actor_user_id=current.user_id,
            resource_type="strategy",
            resource_id=strategy.id,
            detail={"errors": errors},
        )
        db.commit()
        raise HTTPException(status_code=422, detail="；".join(errors))
    strategy.status = "validated"
    add_audit_log(
        db,
        event_type="strategy.validate",
        result="success",
        actor_user_id=current.user_id,
        resource_type="strategy",
        resource_id=strategy.id,
    )
    db.commit()
    return _strategy(db, strategy.id)


def _assert_live_web_control(request: Request, strategy: StrategyConfig) -> None:
    settings = request.app.state.settings
    if (
        settings.execution_mode != "live"
        or not settings.execution_worker_enabled
        or settings.live_strategy_id != strategy.id
    ):
        raise HTTPException(status_code=409, detail="该策略不在当前实盘执行授权范围内")
    connection = strategy.connection
    if (
        connection is None
        or connection.environment != "live"
        or connection.purpose != "trading"
        or connection.status != "valid"
    ):
        raise HTTPException(status_code=409, detail="策略未绑定有效的 Gate 实盘交易连接")
    try:
        build_execution_authority(settings).assert_strategy(
            environment="live",
            contract=strategy.symbol,
            leverage=strategy.leverage,
            base_margin_usdt=strategy.base_margin_usdt,
        )
    except ExecutionAuthorityDenied as error:
        raise HTTPException(status_code=409, detail="策略参数超出服务器实盘安全上限") from error


def _compact_decimal(value: Decimal) -> str:
    return format(value.normalize(), "f")


def _assert_hot_update_order_authority(
    request: Request,
    strategy: StrategyConfig,
    contract: ContractCache,
) -> None:
    try:
        base_quantity = contracts_for_margin(
            strategy.base_margin_usdt,
            strategy.leverage,
            contract.mark_price,
            contract.quanto_multiplier,
            contract.order_size_step,
            contract.order_size_min,
            contract.order_size_max,
        )
        active_rules = strategy.replenishment_rules[: strategy.max_layers]
        maximum_multiple = max(rule.quantity_multiple for rule in active_rules)
        tail_quantity = base_quantity * maximum_multiple
        rolling_base_quantity = base_quantity * (
            Decimal("2") if strategy.opening_double_enabled else Decimal("1")
        )
        base_quantity_to_close = (
            rolling_base_quantity * Decimal("0.50")
        ).to_integral_value(rounding=ROUND_CEILING)
        maximum_order = tail_quantity + base_quantity_to_close
        initial_units = Decimal("2") if strategy.opening_double_enabled else Decimal("1")
        per_side_units = initial_units + sum(
            (rule.quantity_multiple for rule in active_rules), start=Decimal("0")
        )
        projected_margin = strategy.base_margin_usdt * Decimal("2") * per_side_units
        build_execution_authority(request.app.state.settings).assert_order(
            environment="live",
            contract=strategy.symbol,
            order_contracts=maximum_order,
            projected_margin_usdt=projected_margin,
        )
    except (ExecutionAuthorityDenied, TypeError, ValueError) as error:
        raise HTTPException(
            status_code=409,
            detail="新首单大小超出服务器实盘订单或总保证金安全上限",
        ) from error


@router.patch("/{strategy_id}/base-margin", response_model=StrategyResponse)
def update_live_base_margin(
    strategy_id: int,
    payload: LiveBaseMarginUpdate,
    request: Request,
    current: UserSession = Depends(require_csrf),
) -> StrategyConfig:
    database = request.app.state.database
    with database.immediate_session() as db:
        strategy = _strategy(db, strategy_id)
        if strategy.status not in {"start_requested", "running"}:
            raise HTTPException(status_code=409, detail="该策略当前不处于运行状态")

        active_runs = list(
            db.scalars(
                select(StrategyRun)
                .where(
                    StrategyRun.strategy_id == strategy.id,
                    StrategyRun.status.in_(_ACTIVE_RUN_STATUSES),
                )
                .order_by(StrategyRun.id.desc())
                .limit(2)
            )
        )
        if len(active_runs) != 1 or active_runs[0].desired_state != "running":
            raise HTTPException(status_code=409, detail="策略活动运行记录不唯一或未处于运行目标")
        run = active_runs[0]

        try:
            snapshot = json.loads(run.config_snapshot_json)
        except (json.JSONDecodeError, TypeError) as error:
            raise HTTPException(status_code=409, detail="活动运行配置快照不可解析") from error
        if not isinstance(snapshot, dict):
            raise HTTPException(status_code=409, detail="活动运行配置快照格式错误")
        try:
            snapshot_margin = Decimal(str(snapshot["base_margin_usdt"]))
        except (KeyError, ValueError) as error:
            raise HTTPException(status_code=409, detail="活动运行配置快照缺少首单大小") from error
        if snapshot_margin != strategy.base_margin_usdt:
            raise HTTPException(status_code=409, detail="策略配置与活动运行快照不一致")

        transient_order = db.scalar(
            select(ManagedOrder.id)
            .where(
                ManagedOrder.run_id == run.id,
                ManagedOrder.status.in_(("prepared", "unknown")),
            )
            .limit(1)
        )
        transient_intent = db.scalar(
            select(ExecutionIntent.id)
            .where(
                ExecutionIntent.run_id == run.id,
                ExecutionIntent.kind.in_(("create_ordinary", "create_price_triggered")),
                ExecutionIntent.status.in_(("prepared", "dispatching", "unknown")),
            )
            .limit(1)
        )
        if transient_order is not None or transient_intent is not None:
            raise HTTPException(status_code=409, detail="存在状态未确定的创建订单，请稍后重试")

        old_margin = strategy.base_margin_usdt
        new_margin = payload.base_margin_usdt
        if new_margin == old_margin:
            return strategy

        strategy.base_margin_usdt = new_margin
        errors = validate_strategy(db, strategy)
        if errors:
            raise HTTPException(status_code=422, detail="；".join(errors))
        _assert_live_web_control(request, strategy)
        contract = db.scalar(
            select(ContractCache).where(
                ContractCache.environment == "live",
                ContractCache.settle == strategy.settle,
                ContractCache.symbol == strategy.symbol,
            )
        )
        if contract is None or contract.mark_price is None:
            raise HTTPException(status_code=409, detail="缺少可用的实盘合约价格规则")
        _assert_hot_update_order_authority(request, strategy, contract)

        snapshot["base_margin_usdt"] = _compact_decimal(new_margin)
        run.config_snapshot_json = json.dumps(
            snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
        run.version += 1
        add_audit_log(
            db,
            event_type="strategy.base_margin.update",
            result="success",
            actor_user_id=current.user_id,
            resource_type="strategy",
            resource_id=strategy.id,
            detail={
                "old_base_margin_usdt": _compact_decimal(old_margin),
                "new_base_margin_usdt": _compact_decimal(new_margin),
                "run_id": run.id,
            },
        )
        db.flush()
        return strategy


@router.patch(
    "/{strategy_id}/cross-first-order-aggregate",
    response_model=CrossFirstOrderAggregateUpdateResponse,
)
def update_live_cross_first_order_aggregate(
    strategy_id: int,
    payload: CrossFirstOrderAggregateUpdate,
    request: Request,
    current: UserSession = Depends(require_csrf),
) -> CrossFirstOrderAggregateUpdateResponse:
    database = request.app.state.database
    with database.immediate_session() as db:
        strategy = _strategy(db, strategy_id)
        if strategy.status not in {"start_requested", "running"}:
            raise HTTPException(status_code=409, detail="该策略当前不处于运行状态")
        _assert_live_web_control(request, strategy)
        active_runs = list(
            db.scalars(
                select(StrategyRun)
                .where(
                    StrategyRun.strategy_id == strategy.id,
                    StrategyRun.status.in_(_ACTIVE_RUN_STATUSES),
                )
                .order_by(StrategyRun.id.desc())
                .limit(2)
            )
        )
        if len(active_runs) != 1 or active_runs[0].desired_state != "running":
            raise HTTPException(
                status_code=409,
                detail="策略活动运行记录不唯一或未处于运行目标",
            )
        run = active_runs[0]
        runtime = db.scalar(
            select(ExecutionRunRuntime).where(
                ExecutionRunRuntime.run_id == run.id
            )
        )
        if runtime is None:
            raise HTTPException(status_code=409, detail="活动运行时状态不存在")
        try:
            snapshot = json.loads(run.config_snapshot_json)
        except (json.JSONDecodeError, TypeError) as error:
            raise HTTPException(status_code=409, detail="活动运行配置快照不可解析") from error
        if not isinstance(snapshot, dict):
            raise HTTPException(status_code=409, detail="活动运行配置快照格式错误")
        snapshot_enabled = snapshot.get(
            "cross_first_order_aggregate_enabled", False
        )
        if type(snapshot_enabled) is not bool:
            raise HTTPException(status_code=409, detail="活动运行聚合配置格式错误")
        if snapshot_enabled != strategy.cross_first_order_aggregate_enabled:
            raise HTTPException(status_code=409, detail="策略配置与活动运行快照不一致")

        transient_order = db.scalar(
            select(ManagedOrder.id)
            .where(
                ManagedOrder.run_id == run.id,
                ManagedOrder.status.in_(
                    ("prepared", "cancel_pending", "unknown")
                ),
            )
            .limit(1)
        )
        transient_intent = db.scalar(
            select(ExecutionIntent.id)
            .where(
                ExecutionIntent.run_id == run.id,
                ExecutionIntent.kind.in_(
                    (
                        "create_ordinary",
                        "create_price_triggered",
                        "cancel_ordinary",
                        "cancel_price_triggered",
                    )
                ),
                ExecutionIntent.status.in_(
                    ("prepared", "dispatching", "unknown")
                ),
            )
            .limit(1)
        )
        if transient_order is not None or transient_intent is not None:
            raise HTTPException(
                status_code=409,
                detail="存在状态未确定的创建或撤销订单，请稍后重试",
            )

        if payload.enabled == strategy.cross_first_order_aggregate_enabled:
            return CrossFirstOrderAggregateUpdateResponse(
                strategy_id=strategy.id,
                enabled=payload.enabled,
                run_id=run.id,
                run_version=run.version,
                runtime_status=runtime.cross_first_order_aggregate_status,
            )

        old_value = strategy.cross_first_order_aggregate_enabled
        strategy.cross_first_order_aggregate_enabled = payload.enabled
        snapshot["cross_first_order_aggregate_enabled"] = payload.enabled
        run.config_snapshot_json = json.dumps(
            snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
        run.version += 1
        if payload.enabled:
            runtime.cross_first_order_aggregate_status = "enabled_waiting_cycle"
        else:
            planned_groups = list(
                db.scalars(
                    select(CrossAggregateGroup).where(
                        CrossAggregateGroup.run_id == run.id,
                        CrossAggregateGroup.status == "planned",
                    )
                )
            )
            for group in planned_groups:
                has_order = db.scalar(
                    select(ManagedOrder.id)
                    .where(
                        ManagedOrder.cross_aggregate_group_id == group.id
                    )
                    .limit(1)
                )
                if has_order is None:
                    group.status = "canceled"
                    group.version += 1
            db.flush()
            active_group = db.scalar(
                select(CrossAggregateGroup.id)
                .where(
                    CrossAggregateGroup.run_id == run.id,
                    CrossAggregateGroup.status.in_(
                        ("planned", "prepared", "active", "draining")
                    ),
                )
                .limit(1)
            )
            active_feature_order = db.scalar(
                select(ManagedOrder.id)
                .where(
                    ManagedOrder.run_id == run.id,
                    ManagedOrder.purpose.in_(
                        ("base_refill", "cross_take_profit")
                    ),
                    ManagedOrder.status.in_(
                        (
                            "prepared", "submitted", "open",
                            "partially_filled", "cancel_pending", "unknown",
                        )
                    ),
                )
                .limit(1)
            )
            runtime.cross_first_order_aggregate_status = (
                "draining"
                if active_group is not None or active_feature_order is not None
                else "disabled"
            )
        runtime.version += 1
        add_audit_log(
            db,
            event_type="strategy.cross_first_order_aggregate.update",
            result="success",
            actor_user_id=current.user_id,
            resource_type="strategy",
            resource_id=strategy.id,
            detail={
                "old_enabled": old_value,
                "new_enabled": payload.enabled,
                "run_id": run.id,
                "runtime_status": runtime.cross_first_order_aggregate_status,
            },
        )
        db.flush()
        return CrossFirstOrderAggregateUpdateResponse(
            strategy_id=strategy.id,
            enabled=payload.enabled,
            run_id=run.id,
            run_version=run.version,
            runtime_status=runtime.cross_first_order_aggregate_status,
        )

@router.post("/{strategy_id}/start", response_model=StrategyCommandResponse, status_code=202)
def start_strategy(
    strategy_id: int,
    request: Request,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> StrategyCommandResponse:
    strategy = _strategy(db, strategy_id)
    _assert_live_web_control(request, strategy)
    errors = validate_strategy(db, strategy)
    if errors:
        raise HTTPException(status_code=422, detail="；".join(errors))
    protected = db.scalar(
        select(StrategyRun)
        .where(StrategyRun.status.in_(_ACTIVE_RUN_STATUSES))
        .order_by(StrategyRun.id.desc())
        .limit(1)
    )
    if protected is not None:
        if protected.strategy_id == strategy.id and strategy.status in {
            "start_requested",
            "running",
        }:
            return StrategyCommandResponse(
                strategy_id=strategy.id,
                strategy_status=strategy.status,
                run_id=protected.id,
                run_status=protected.status,
            )
        if protected.strategy_id == strategy.id and strategy.status == "error":
            strategy.status = "start_requested"
            add_audit_log(
                db,
                event_type="strategy.restart.request",
                result="success",
                actor_user_id=current.user_id,
                resource_type="strategy",
                resource_id=strategy.id,
                detail={"run_id": protected.id, "symbol": protected.contract},
            )
            db.commit()
            return StrategyCommandResponse(
                strategy_id=strategy.id,
                strategy_status=strategy.status,
                run_id=protected.id,
                run_status=protected.status,
            )
        raise HTTPException(status_code=409, detail="已有未收口的实盘策略运行")
    strategy.status = "start_requested"
    add_audit_log(
        db,
        event_type="strategy.start.request",
        result="success",
        actor_user_id=current.user_id,
        resource_type="strategy",
        resource_id=strategy.id,
        detail={"symbol": strategy.symbol},
    )
    db.commit()
    return StrategyCommandResponse(
        strategy_id=strategy.id,
        strategy_status=strategy.status,
    )


@router.post("/{strategy_id}/close", response_model=StrategyCommandResponse, status_code=202)
def close_strategy(
    strategy_id: int,
    request: Request,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> StrategyCommandResponse:
    strategy = _strategy(db, strategy_id)
    _assert_live_web_control(request, strategy)
    run = db.scalar(
        select(StrategyRun)
        .where(
            StrategyRun.strategy_id == strategy.id,
            StrategyRun.status.in_(_ACTIVE_RUN_STATUSES),
        )
        .order_by(StrategyRun.id.desc())
        .limit(1)
    )
    if run is None:
        raise HTTPException(status_code=409, detail="该策略当前没有可平仓的运行")
    if strategy.status != "close_requested":
        strategy.status = "close_requested"
        add_audit_log(
            db,
            event_type="strategy.close.request",
            result="success",
            actor_user_id=current.user_id,
            resource_type="strategy",
            resource_id=strategy.id,
            detail={"run_id": run.id, "symbol": run.contract},
        )
        db.commit()
    return StrategyCommandResponse(
        strategy_id=strategy.id,
        strategy_status=strategy.status,
        run_id=run.id,
        run_status=run.status,
    )


@router.post("/{strategy_id}/preview", response_model=StrategyPreviewResponse)
def strategy_preview(
    strategy_id: int,
    _current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> StrategyPreviewResponse:
    strategy = _strategy(db, strategy_id)
    rows = preview_strategy(strategy)
    warnings = ["预览不包含手续费、资金费、滑点和强平价格变化"]
    if strategy.max_layers > strategy.risk_warning_layer:
        warnings.append(f"补仓超过第 {strategy.risk_warning_layer} 层后属于高风险区")
    return StrategyPreviewResponse(
        combination_mode="tail_plus_layer_decaying_base_share",
        first_order_share="50% ÷ N，四舍五入，最低 1 张",
        checkpoints=[
            PreviewRow(
                layer=row.layer,
                replenishment_units=_plain_decimal(row.replenishment_units),
                normal_units=_plain_decimal(row.normal_units),
                opening_double_units=_plain_decimal(row.opening_double_units),
                normal_margin=_plain_decimal(row.normal_margin),
                opening_double_margin=_plain_decimal(row.opening_double_margin),
                normal_notional=_plain_decimal(row.normal_notional),
                opening_double_notional=_plain_decimal(row.opening_double_notional),
            )
            for row in rows
        ],
        warnings=warnings,
    )


@router.post("/{strategy_id}/clone", response_model=StrategyResponse, status_code=201)
def clone_strategy(
    strategy_id: int,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> StrategyConfig:
    source = _strategy(db, strategy_id)
    clone = StrategyConfig(
        name=f"{source.name}（副本）",
        api_connection_id=source.api_connection_id,
        symbol=source.symbol,
        cycle_mode=source.cycle_mode,
        leverage=source.leverage,
        base_margin_usdt=source.base_margin_usdt,
        opening_double_enabled=source.opening_double_enabled,
        cross_first_order_aggregate_enabled=(
            source.cross_first_order_aggregate_enabled
        ),
        max_layers=source.max_layers,
        risk_warning_layer=source.risk_warning_layer,
        status="draft",
    )
    clone.replenishment_rules = [
        ReplenishmentRuleModel(
            layer_no=rule.layer_no,
            quantity_multiple=rule.quantity_multiple,
            price_gap_rate=rule.price_gap_rate,
            callback_rate=rule.callback_rate,
        )
        for rule in source.replenishment_rules
    ]
    clone.take_profit_tiers = [
        TakeProfitTierModel(
            tier_no=tier.tier_no,
            activation_profit_rate=tier.activation_profit_rate,
            peak_drawdown_rate=tier.peak_drawdown_rate,
        )
        for tier in source.take_profit_tiers
    ]
    db.add(clone)
    db.flush()
    add_audit_log(db, event_type="strategy.clone", result="success", actor_user_id=current.user_id, resource_type="strategy", resource_id=clone.id)
    db.commit()
    return _strategy(db, clone.id)


@router.post("/{strategy_id}/disable", response_model=StrategyResponse)
def disable_strategy(
    strategy_id: int,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> StrategyConfig:
    strategy = _strategy(db, strategy_id)
    strategy.status = "disabled"
    add_audit_log(db, event_type="strategy.disable", result="success", actor_user_id=current.user_id, resource_type="strategy", resource_id=strategy.id)
    db.commit()
    return _strategy(db, strategy.id)


@router.delete("/{strategy_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_strategy(
    strategy_id: int,
    current: UserSession = Depends(require_csrf),
    db: Session = Depends(get_db_session),
) -> None:
    strategy = _strategy(db, strategy_id)
    add_audit_log(db, event_type="strategy.delete", result="success", actor_user_id=current.user_id, resource_type="strategy", resource_id=strategy.id, detail={"name": strategy.name})
    db.delete(strategy)
    db.commit()


def _plain_decimal(value) -> str:
    rendered = format(value, "f")
    if "." in rendered:
        rendered = rendered.rstrip("0").rstrip(".")
    return rendered or "0"
