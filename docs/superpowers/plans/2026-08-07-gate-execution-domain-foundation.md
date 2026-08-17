# Gate Execution Domain Foundation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 建立 Gate 多空双开执行引擎的可迁移运行时数据模型、纯策略计算核心和事务仓储，为后续 TestNet 下单 worker 提供确定、可恢复、可单测的基础。

**Architecture:** 本计划不连接 Gate、不发订单，也不修改网页；它先把执行数学与数据库状态独立出来。纯领域函数只接收 `Decimal` 和不可变数据对象，SQLAlchemy 仓储负责运行实例、双边轮次、虚拟批次、外部动作与单 worker 租约，Alembic 负责现有 SQLite 数据库的无损升级。

**Tech Stack:** Python 3.10、FastAPI、SQLAlchemy 2、SQLite WAL、Alembic、Pydantic、pytest

**实施状态：** 2026-08-08 完成。Task 1–9 已实现并通过本计划末尾记录的独立验证；当前阶段没有启用 Gate 写操作。

---

## 实施分段

完整设计分成三个连续、可独立验收的实施计划：

1. 本计划：执行领域与持久化基础。
2. 后续计划：Gate TestNet 交易连接、REST/WS 适配器、订单协调、恢复、风险监控和唯一 worker。
3. 后续计划：运行控制网页、PushPlus、Docker 部署与 TestNet 验收。

本计划完成时不会产生任何真实或模拟交易请求。它的完成标准是纯策略结果确定、数据库可迁移、关键写入幂等、重启后状态可重建。

## 文件职责图

新增文件：

- `backend/alembic.ini`：Alembic 本地配置。
- `backend/alembic/env.py`：从应用设置读取数据库 URL，并加载 SQLAlchemy metadata。
- `backend/alembic/script.py.mako`：迁移模板。
- `backend/alembic/versions/20260806_00_readonly_baseline.py`：一期只读控制台的完整空库基线。
- `backend/alembic/versions/20260807_01_execution_foundation.py`：从一期基线增加执行基础表和逐笔成交表。
- `backend/app/domain/execution/types.py`：执行枚举和不可变值对象。
- `backend/app/domain/execution/pricing.py`：张数、价格档位和触发方向取整。
- `backend/app/domain/execution/replenishment.py`：补仓激活、极值和回调目标纯状态机。
- `backend/app/domain/execution/ledger.py`：滚动基准仓、尾单组合和实际成交分配。
- `backend/app/domain/execution/take_profit.py`：组合利润、四档升级和退出触发价。
- `backend/app/domain/execution/risk.py`：预算与 MMR 风险决策。
- `backend/app/services/execution_repository.py`：运行实例、轮次、批次、幂等动作和租约事务。
- `backend/tests/test_execution_migrations.py`：空库和一期旧库迁移。
- `backend/tests/test_execution_models.py`：运行时表约束和关系。
- `backend/tests/test_execution_pricing.py`：保证金转张数和方向取整。
- `backend/tests/test_replenishment_state.py`：多空对称回调状态机。
- `backend/tests/test_virtual_ledger.py`：滚动基准仓和成交分配。
- `backend/tests/test_take_profit_state.py`：四档组合移动止盈。
- `backend/tests/test_risk_policy.py`：预算和 MMR 分区。
- `backend/tests/test_execution_repository.py`：幂等与租约并发语义。

修改文件：

- `backend/pyproject.toml`：增加 Alembic。
- `backend/app/models.py`：增加执行运行时 ORM 模型。
- `backend/app/core/database.py`：开启 WAL、busy timeout，并提供迁移入口。
- `backend/app/main.py`：应用启动时执行迁移而不是只调用 `create_all()`。
- `backend/tests/conftest.py`：统一通过迁移创建测试数据库。
- `README.md`：记录数据库备份与升级命令。

### Task 1: 引入可重复数据库迁移

**Files:**
- Create: `backend/alembic.ini`
- Create: `backend/alembic/env.py`
- Create: `backend/alembic/script.py.mako`
- Create: `backend/alembic/versions/20260806_00_readonly_baseline.py`
- Modify: `backend/pyproject.toml`
- Modify: `backend/app/core/database.py`
- Modify: `backend/app/main.py`
- Modify: `backend/tests/conftest.py`
- Test: `backend/tests/test_execution_migrations.py`

- [x] **Step 1: 写空库和一期旧库迁移失败测试**

```python
# backend/tests/test_execution_migrations.py
from sqlalchemy import inspect

from app.core.database import Database
from app.models import (
    ApiConnection, AuditLog, Base, ContractCache, ReplenishmentRuleModel,
    StrategyConfig, TakeProfitTierModel, User, UserSession,
)


LEGACY_TABLES = [
    User.__table__, UserSession.__table__, ApiConnection.__table__,
    ContractCache.__table__, StrategyConfig.__table__,
    ReplenishmentRuleModel.__table__, TakeProfitTierModel.__table__, AuditLog.__table__,
]


def test_migrate_empty_database_creates_existing_tables(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'empty.db'}")
    database.migrate()
    names = set(inspect(database.engine).get_table_names())
    assert {"users", "api_connections", "strategy_configs"} <= names


def test_migrate_stamps_existing_readonly_database_before_upgrade(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'legacy.db'}")
    Base.metadata.create_all(database.engine, tables=LEGACY_TABLES)
    assert "alembic_version" not in inspect(database.engine).get_table_names()
    database.migrate()
    assert "alembic_version" in inspect(database.engine).get_table_names()


def test_migrate_is_idempotent(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'repeat.db'}")
    database.migrate()
    database.migrate()
    assert "alembic_version" in inspect(database.engine).get_table_names()
```

- [x] **Step 2: 运行测试确认缺少迁移入口**

Run: `cd backend && python3 -m pytest tests/test_execution_migrations.py -q`

Expected: FAIL，提示 `Database` 没有 `migrate`。

- [x] **Step 3: 增加 Alembic 依赖和同步迁移入口**

在 `backend/pyproject.toml` 的运行依赖中增加：

```toml
"alembic>=1.16,<2",
```

在 `backend/app/core/database.py` 增加：

```python
from alembic import command
from alembic.config import Config
from pathlib import Path
from sqlalchemy import inspect


def _alembic_config(url: str) -> Config:
    backend_root = Path(__file__).resolve().parents[2]
    config = Config(str(backend_root / "alembic.ini"))
    config.set_main_option("script_location", str(backend_root / "alembic"))
    config.set_main_option("sqlalchemy.url", url.replace("%", "%%"))
    return config


class Database:
    # 保留现有 __init__、session 和 check_database
    def migrate(self) -> None:
        config = _alembic_config(str(self.engine.url))
        table_names = set(inspect(self.engine).get_table_names())
        legacy_tables = {"users", "sessions", "api_connections", "contract_cache", "strategy_configs", "replenishment_rules", "take_profit_tiers", "audit_logs"}
        if "alembic_version" not in table_names and legacy_tables <= table_names:
            command.stamp(config, "20260806_00")
        elif "alembic_version" not in table_names and table_names:
            raise RuntimeError("database schema is neither empty nor a supported readonly baseline")
        command.upgrade(config, "head")
```

SQLite connect hook 同时执行：

```python
cursor.execute("PRAGMA foreign_keys=ON")
cursor.execute("PRAGMA journal_mode=WAL")
cursor.execute("PRAGMA busy_timeout=5000")
```

把 `backend/app/main.py` lifespan 中的 `configured_database.create_all()` 改为：

```python
configured_database.migrate()
```

- [x] **Step 4: 配置 Alembic metadata 和首个完整基线迁移**

`backend/alembic/env.py` 必须导入：

```python
from app.models import Base

target_metadata = Base.metadata
```

迁移 `20260806_00_readonly_baseline.py` 的 `upgrade()` 必须创建当前一期全部既有表；它只用于空库。`Database.migrate()` 检测到完整一期旧表且没有 `alembic_version` 时，先 `stamp` 到该基线，再继续升级，因此不会重复创建或删除用户、连接、策略和审计数据。任何只存在部分一期表的数据库都必须拒绝自动猜测。

`20260807_01_execution_foundation.py` 在 Task 2 增加七张执行表；所有 `Numeric` 精度、外键、唯一约束和索引必须与 `app.models` 一致。它的 `downgrade()` 只按外键逆序删除执行表，不删除一期数据。

- [x] **Step 5: 更新测试 fixture 并验证迁移**

把 `backend/tests/conftest.py` 中测试应用创建前的数据库初始化统一交给 `create_app` lifespan，不再直接调用 `Base.metadata.create_all()`。

Run: `cd backend && python3 -m pytest tests/test_execution_migrations.py tests/test_database.py tests/test_system_api.py -q`

Expected: PASS。

- [x] **Step 6: 提交迁移基础**

```bash
git add backend/alembic.ini backend/alembic backend/pyproject.toml backend/app/core/database.py backend/app/main.py backend/tests/conftest.py backend/tests/test_execution_migrations.py
git commit -m "feat: add execution database migrations"
```

### Task 2: 定义执行状态、逐笔成交和值对象

**Files:**
- Create: `backend/app/domain/execution/__init__.py`
- Create: `backend/app/domain/execution/types.py`
- Modify: `backend/app/models.py`
- Create: `backend/alembic/versions/20260807_01_execution_foundation.py`
- Test: `backend/tests/test_execution_models.py`

- [x] **Step 1: 写运行表默认值、唯一性和关系测试**

```python
import pytest
from sqlalchemy import inspect
from sqlalchemy.exc import IntegrityError

from app.core.database import Database
from app.models import ApiConnection, ManagedOrder, SideCycle, StrategyConfig, StrategyRun


@pytest.fixture
def database(test_context):
    return test_context[1]


@pytest.fixture
def strategy(database):
    with database.session() as session:
        connection = ApiConnection(
            name="testnet-trading-fixture",
            environment="testnet",
            api_key_masked="test••••key",
            api_key_encrypted="encrypted-test-key",
            api_secret_encrypted="encrypted-test-secret",
            status="valid",
        )
        session.add(connection)
        session.flush()
        item = StrategyConfig(
            name="execution-fixture",
            api_connection_id=connection.id,
            symbol="BTC_USDT",
        )
        session.add(item)
        session.commit()
        return item


@pytest.fixture
def strategy_run(database, strategy):
    with database.session() as session:
        run = StrategyRun(
            strategy_id=strategy.id,
            api_connection_id=strategy.api_connection_id,
            environment="testnet",
            source_namespace="testnet.gate.account-1.usdt",
            status="starting",
            desired_state="running",
            config_snapshot_json="{}",
        )
        session.add(run)
        session.commit()
        return run


@pytest.fixture
def side_cycle(database, strategy_run):
    with database.session() as session:
        cycle = SideCycle(run_id=strategy_run.id, side="long", cycle_no=1, status="opening")
        session.add(cycle)
        session.commit()
        return cycle


def test_run_has_two_independent_side_cycles(database, strategy):
    run = StrategyRun(
        strategy_id=strategy.id,
        api_connection_id=strategy.api_connection_id,
        environment="testnet",
        source_namespace="testnet.gate.account-1.usdt",
        status="starting",
        desired_state="running",
        config_snapshot_json="{}",
    )
    run.side_cycles = [
        SideCycle(side="long", cycle_no=1, status="opening"),
        SideCycle(side="short", cycle_no=1, status="opening"),
    ]
    with database.session() as session:
        session.add(run)
        session.commit()
        assert {cycle.side for cycle in run.side_cycles} == {"long", "short"}


def test_client_tag_is_globally_unique(database, strategy_run, side_cycle):
    first = ManagedOrder(run_id=strategy_run.id, side_cycle_id=side_cycle.id, side="long", source_namespace=strategy_run.source_namespace, purpose="initial", client_tag="t-q_1_l_i_1", status="prepared", requested_quantity=1)
    duplicate = ManagedOrder(run_id=strategy_run.id, side_cycle_id=side_cycle.id, side="long", source_namespace=strategy_run.source_namespace, purpose="initial", client_tag="t-q_1_l_i_1", status="prepared", requested_quantity=1)
    with database.session() as session:
        session.add(first)
        session.commit()
        session.add(duplicate)
        with pytest.raises(IntegrityError):
            session.commit()


def test_runtime_migration_creates_all_execution_tables(tmp_path):
    database = Database(f"sqlite:///{tmp_path / 'runtime.db'}")
    database.migrate()
    names = set(inspect(database.engine).get_table_names())
    assert {"strategy_runs", "side_cycles", "virtual_batches", "managed_orders", "execution_fills", "execution_intents", "worker_leases"} <= names
```

- [x] **Step 2: 运行测试确认模型缺失**

Run: `cd backend && python3 -m pytest tests/test_execution_models.py -q`

Expected: FAIL，无法导入 `StrategyRun` 等模型。

- [x] **Step 3: 创建统一执行类型**

`backend/app/domain/execution/types.py` 定义以下稳定枚举，ORM 与 API 只能持久化这些字符串值：

```python
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum


class Side(str, Enum):
    LONG = "long"
    SHORT = "short"


class RunStatus(str, Enum):
    STARTING = "starting"
    RUNNING = "running"
    PAUSED = "paused"
    STOPPED = "stopped"
    RECONCILING = "reconciling"
    ERROR = "error"


class OrderPurpose(str, Enum):
    INITIAL = "initial"
    REPLENISHMENT = "replenishment"
    TAKE_PROFIT = "take_profit"
    EMERGENCY_CLOSE = "emergency_close"


@dataclass(frozen=True)
class ReplenishmentTracker:
    armed: bool = False
    extremum_price: Decimal | None = None
    target_price: Decimal | None = None


@dataclass(frozen=True)
class VirtualBatchView:
    id: int
    sequence_no: int
    original_quantity: Decimal
    remaining_quantity: Decimal
    average_price: Decimal


@dataclass(frozen=True)
class AggregateSlice:
    base_batch_id: int
    tail_batch_id: int
    base_quantity: Decimal
    tail_quantity: Decimal
    quantity: Decimal
    average_price: Decimal
```

- [x] **Step 4: 增加七张执行运行表**

`backend/app/models.py` 增加：

```text
StrategyRun
  strategy_id, api_connection_id, environment, source_namespace
  status, desired_state, config_snapshot_json
  started_at, stopped_at, last_error_code, version

SideCycle
  run_id, side, cycle_no, status, next_layer
  last_fill_price, armed, extremum_price
  peak_profit_rate, active_tier, version
  UNIQUE(run_id, side, cycle_no)

VirtualBatch
  side_cycle_id, sequence_no, layer_no, source_order_id
  original_quantity, remaining_quantity, average_price, opened_at
  UNIQUE(side_cycle_id, sequence_no)
  UNIQUE(source_order_id)

ManagedOrder
  run_id, side_cycle_id, side, source_namespace, purpose, client_tag, gate_order_id
  status, requested_quantity, filled_quantity, average_fill_price
  trigger_price, reduce_only, layer_no, attempt_no, gate_update_id
  UNIQUE(client_tag)

ExecutionFill
  source_namespace, managed_order_id, gate_trade_id
  quantity, price, fee, occurred_at
  UNIQUE(source_namespace, gate_trade_id)

ExecutionIntent
  run_id, side, kind, idempotency_key, payload_json
  status, gate_order_id, error_code, attempt_no
  UNIQUE(idempotency_key)

WorkerLease
  name, holder_id, heartbeat_at, expires_at
  PRIMARY KEY(name)
```

SQLite 中的数量、成交价、手续费和利润率通过 `CanonicalDecimal` 以固定宽度规范文本持久化，避免 SQLite `NUMERIC` 浮点转换损失精度；JSON 使用 `Text` 并通过服务层做确定性序列化。所有状态默认值写入迁移的 `server_default`，不能只依赖 Python 默认值。逐笔成交必须单独保存，不能只保留订单累计成交量，否则乱序或重放时无法证明虚拟批次数量正确。

- [x] **Step 5: 运行模型和迁移测试**

Run: `cd backend && python3 -m pytest tests/test_execution_models.py tests/test_execution_migrations.py -q`

Expected: PASS。

- [x] **Step 6: 提交执行模型**

```bash
git add backend/app/domain/execution backend/app/models.py backend/alembic/versions/20260807_01_execution_foundation.py backend/tests/test_execution_models.py
git commit -m "feat: persist strategy execution state"
```

### Task 3: 实现保证金转张数与触发价取整

**Files:**
- Create: `backend/app/domain/execution/pricing.py`
- Test: `backend/tests/test_execution_pricing.py`

- [x] **Step 1: 写方向敏感的精度测试**

```python
import pytest
from decimal import Decimal as D

from app.domain.execution.pricing import contracts_for_margin, round_trigger_price


def test_contracts_floor_without_exceeding_budget():
    assert contracts_for_margin(
        margin=D("2.5"), leverage=D("20"), price=D("12.34"),
        quanto_multiplier=D("0.01"), size_step=D("1"), size_min=D("1"), size_max=D("100000"),
    ) == D("405")


def test_greater_equal_trigger_rounds_up_and_less_equal_rounds_down():
    assert round_trigger_price(D("1.23456"), D("0.001"), rule="gte") == D("1.235")
    assert round_trigger_price(D("1.23456"), D("0.001"), rule="lte") == D("1.234")


def test_rejects_order_below_minimum():
    with pytest.raises(ValueError, match="minimum"):
        contracts_for_margin(D("0.01"), D("1"), D("100"), D("1"), D("1"), D("1"), D("1000"))
```

- [x] **Step 2: 运行测试确认模块缺失**

Run: `cd backend && python3 -m pytest tests/test_execution_pricing.py -q`

Expected: FAIL，无法导入 `pricing`。

- [x] **Step 3: 写最小精度实现**

```python
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from typing import Literal


def floor_to_step(value: Decimal, step: Decimal) -> Decimal:
    if value <= 0 or step <= 0:
        raise ValueError("value and step must be positive")
    return (value / step).to_integral_value(rounding=ROUND_FLOOR) * step


def contracts_for_margin(
    margin: Decimal,
    leverage: Decimal,
    price: Decimal,
    quanto_multiplier: Decimal,
    size_step: Decimal,
    size_min: Decimal,
    size_max: Decimal | None,
) -> Decimal:
    if min(margin, leverage, price, quanto_multiplier, size_step, size_min) <= 0:
        raise ValueError("pricing inputs must be positive")
    quantity = floor_to_step(margin * leverage / (price * quanto_multiplier), size_step)
    if quantity < size_min:
        raise ValueError("quantity is below contract minimum")
    if size_max is not None:
        quantity = min(quantity, floor_to_step(size_max, size_step))
    return quantity


def round_trigger_price(
    price: Decimal,
    tick: Decimal,
    *,
    rule: Literal["gte", "lte"],
) -> Decimal:
    if price <= 0 or tick <= 0:
        raise ValueError("price and tick must be positive")
    rounding = ROUND_CEILING if rule == "gte" else ROUND_FLOOR
    return (price / tick).to_integral_value(rounding=rounding) * tick
```

- [x] **Step 4: 添加边界和性质测试**

覆盖 `size_max`、非整数 `size_step`、精确档位不变化、零值/负值拒绝，并断言折算后的名义价值不超过 `margin × leverage`。

- [x] **Step 5: 运行测试并提交**

Run: `cd backend && python3 -m pytest tests/test_execution_pricing.py -q`

Expected: PASS。

```bash
git add backend/app/domain/execution/pricing.py backend/tests/test_execution_pricing.py
git commit -m "feat: calculate executable contract quantities"
```

### Task 4: 实现补仓回调纯状态机

**Files:**
- Create: `backend/app/domain/execution/replenishment.py`
- Test: `backend/tests/test_replenishment_state.py`

- [x] **Step 1: 写多单下探和空单上冲的镜像测试**

```python
import pytest
from decimal import Decimal as D

from app.domain.execution.replenishment import advance_replenishment
from app.domain.execution.types import ReplenishmentTracker, Side


def test_long_arms_at_gap_and_tracks_new_low():
    waiting = advance_replenishment(Side.LONG, D("100"), D("2"), D("0.5"), D("98.1"), ReplenishmentTracker())
    assert waiting.armed is False
    armed = advance_replenishment(Side.LONG, D("100"), D("2"), D("0.5"), D("98"), waiting)
    assert armed.extremum_price == D("98")
    lower = advance_replenishment(Side.LONG, D("100"), D("2"), D("0.5"), D("96"), armed)
    assert lower.extremum_price == D("96")
    assert lower.target_price == D("96.480")


def test_short_arms_at_gap_and_tracks_new_high():
    armed = advance_replenishment(Side.SHORT, D("100"), D("2"), D("0.5"), D("102"), ReplenishmentTracker())
    higher = advance_replenishment(Side.SHORT, D("100"), D("2"), D("0.5"), D("104"), armed)
    assert higher.extremum_price == D("104")
    assert higher.target_price == D("103.480")
```

- [x] **Step 2: 运行测试确认模块缺失**

Run: `cd backend && python3 -m pytest tests/test_replenishment_state.py -q`

Expected: FAIL。

- [x] **Step 3: 实现无副作用状态推进**

```python
from decimal import Decimal

from .types import ReplenishmentTracker, Side


HUNDRED = Decimal("100")


def advance_replenishment(
    side: Side,
    last_fill_price: Decimal,
    gap_rate: Decimal,
    callback_rate: Decimal,
    current_price: Decimal,
    previous: ReplenishmentTracker,
) -> ReplenishmentTracker:
    if min(last_fill_price, gap_rate, callback_rate, current_price) <= 0:
        raise ValueError("replenishment inputs must be positive")
    if gap_rate >= HUNDRED or callback_rate >= HUNDRED:
        raise ValueError("replenishment rates must be below 100")
    activation = last_fill_price * (
        Decimal("1") - gap_rate / HUNDRED
        if side is Side.LONG
        else Decimal("1") + gap_rate / HUNDRED
    )
    if not previous.armed:
        reached = current_price <= activation if side is Side.LONG else current_price >= activation
        if not reached:
            return previous
        extremum = current_price
    else:
        assert previous.extremum_price is not None
        extremum = min(previous.extremum_price, current_price) if side is Side.LONG else max(previous.extremum_price, current_price)
    target = extremum * (
        Decimal("1") + callback_rate / HUNDRED
        if side is Side.LONG
        else Decimal("1") - callback_rate / HUNDRED
    )
    return ReplenishmentTracker(True, extremum, target)
```

- [x] **Step 4: 补齐非激活、不回退极值、非法比例测试**

明确百分比以 `2` 和 `0.5` 表示，而不是 `0.02` 和 `0.005`。拒绝 `gap_rate >= 100` 或 `callback_rate >= 100`。

- [x] **Step 5: 运行测试并提交**

Run: `cd backend && python3 -m pytest tests/test_replenishment_state.py -q`

Expected: PASS。

```bash
git add backend/app/domain/execution/replenishment.py backend/tests/test_replenishment_state.py
git commit -m "feat: track replenishment callback extrema"
```

### Task 5: 实现滚动基准仓虚拟账本

**Files:**
- Create: `backend/app/domain/execution/ledger.py`
- Test: `backend/tests/test_virtual_ledger.py`

- [x] **Step 1: 写组合选择、单批次和基准接替测试**

```python
import pytest
from decimal import Decimal as D

from app.domain.execution.ledger import allocate_exit, select_aggregate_slice
from app.domain.execution.types import VirtualBatchView


def batch(id, sequence, original, remaining, price):
    return VirtualBatchView(id, sequence, D(original), D(remaining), D(price))


def test_selects_newest_tail_plus_ten_percent_of_oldest_original():
    result = select_aggregate_slice((batch(1, 1, "2", "2", "100"), batch(2, 2, "1", "1", "90")), D("0.10"))
    assert result.base_quantity == D("0.2")
    assert result.tail_quantity == D("1")
    assert result.quantity == D("1.2")
    assert result.average_price == D("91.66666666666666666666666667")


def test_only_remaining_batch_uses_whole_quantity_once():
    result = select_aggregate_slice((batch(7, 7, "3", "1.4", "95"),), D("0.10"))
    assert result.base_batch_id == result.tail_batch_id == 7
    assert result.quantity == D("1.4")
    assert result.base_quantity == D("0")


def test_exit_allocates_tail_before_base_and_promotes_next_oldest():
    batches = (batch(1, 1, "2", "0.2", "100"), batch(2, 2, "1", "1", "95"), batch(3, 3, "1", "1", "90"))
    aggregate = select_aggregate_slice(batches, D("0.10"))
    updated, allocations = allocate_exit(batches, aggregate, D("1.2"))
    assert allocations == ((3, D("1")), (1, D("0.2")))
    next_aggregate = select_aggregate_slice(updated, D("0.10"))
    assert next_aggregate.base_batch_id == next_aggregate.tail_batch_id == 2
```

- [x] **Step 2: 运行测试确认模块缺失**

Run: `cd backend && python3 -m pytest tests/test_virtual_ledger.py -q`

Expected: FAIL。

- [x] **Step 3: 实现确定性选择和实际成交分配**

`select_aggregate_slice()` 必须：

1. 过滤 `remaining_quantity == 0` 的批次。
2. 按 `sequence_no` 升序排序。
3. 一批时取全部剩余数量，不能再加自身 10%。
4. 多批时尾单取最新批次全部剩余数量；基准份额为 `min(最老批次剩余量, 最老批次原始量 × share)`。
5. 使用数量加权实际成交价计算组合均价。

`allocate_exit()` 必须先扣尾单，再扣本轮基准份额；实际成交小于组合量时只扣实际值，实际成交大于组合量时抛错。返回按原顺序排列的不可变批次和 `(batch_id, quantity)` 分配记录。

- [x] **Step 4: 添加部分成交和小数精度测试**

覆盖只成交尾单一部分、恰好成交尾单、尾单加部分基准、基准剩余量少于固定 10%、空账本和超量成交拒绝。

- [x] **Step 5: 运行测试并提交**

Run: `cd backend && python3 -m pytest tests/test_virtual_ledger.py -q`

Expected: PASS。

```bash
git add backend/app/domain/execution/ledger.py backend/tests/test_virtual_ledger.py
git commit -m "feat: maintain rolling aggregate ledger"
```

### Task 6: 实现四档组合移动止盈

**Files:**
- Create: `backend/app/domain/execution/take_profit.py`
- Test: `backend/tests/test_take_profit_state.py`

- [x] **Step 1: 写组合利润率、档位升级和多空触发价测试**

```python
from decimal import Decimal as D

from app.domain.execution.take_profit import advance_take_profit, profit_rate, trigger_price
from app.domain.execution.types import Side, TakeProfitTracker


def test_profit_rate_is_price_return_not_margin_roe():
    assert profit_rate(Side.LONG, D("100"), D("102.2")) == D("2.2")
    assert profit_rate(Side.SHORT, D("100"), D("97.8")) == D("2.2")


def test_peak_upgrades_tier_and_never_downgrades_before_fill():
    first = advance_take_profit(None, D("1.5"))
    assert first.active_tier == 1 and first.trigger_rate == D("1.275")
    fourth = advance_take_profit(first, D("4"))
    assert fourth.active_tier == 4 and fourth.trigger_rate == D("3.6")
    pullback = advance_take_profit(fourth, D("3.7"))
    assert pullback.active_tier == 4 and pullback.peak_rate == D("4")


def test_trigger_prices_are_symmetric():
    assert trigger_price(Side.LONG, D("100"), D("1.275")) == D("101.275")
    assert trigger_price(Side.SHORT, D("100"), D("1.275")) == D("98.725")
```

- [x] **Step 2: 扩展值对象并确认测试失败**

在 `types.py` 增加：

```python
@dataclass(frozen=True)
class TakeProfitTracker:
    active_tier: int | None = None
    peak_rate: Decimal = Decimal("0")
    trigger_rate: Decimal | None = None
```

Run: `cd backend && python3 -m pytest tests/test_take_profit_state.py -q`

Expected: FAIL，缺少函数。

- [x] **Step 3: 实现固定四档规则**

```python
DEFAULT_TIERS = (
    (1, Decimal("1.5"), Decimal("15")),
    (2, Decimal("2.2"), Decimal("10")),
    (3, Decimal("3.5"), Decimal("10")),
    (4, Decimal("4.0"), Decimal("10")),
)


def profit_rate(side: Side, average_price: Decimal, current_price: Decimal) -> Decimal:
    if min(average_price, current_price) <= 0:
        raise ValueError("prices must be positive")
    move = (current_price - average_price) / average_price * Decimal("100")
    return move if side is Side.LONG else -move


def advance_take_profit(previous: TakeProfitTracker | None, current_rate: Decimal) -> TakeProfitTracker:
    peak = max(previous.peak_rate if previous else Decimal("0"), current_rate)
    reached = [tier for tier in DEFAULT_TIERS if peak >= tier[1]]
    if not reached:
        return TakeProfitTracker(None, peak, None)
    tier_no, _activation, drawdown = reached[-1]
    return TakeProfitTracker(tier_no, peak, peak * (Decimal("1") - drawdown / Decimal("100")))


def trigger_price(side: Side, average_price: Decimal, rate: Decimal) -> Decimal:
    factor = Decimal("1") + rate / Decimal("100") if side is Side.LONG else Decimal("1") - rate / Decimal("100")
    return average_price * factor
```

- [x] **Step 4: 覆盖未激活、负利润和峰值保持**

断言未达 1.5% 时 `trigger_rate is None`；利润转负不会降低历史峰值；新的组合必须用 `previous=None` 从第一档重新开始。

- [x] **Step 5: 运行测试并提交**

Run: `cd backend && python3 -m pytest tests/test_take_profit_state.py tests/test_strategy_math.py -q`

Expected: PASS，且不破坏现有策略预览数学。

```bash
git add backend/app/domain/execution/types.py backend/app/domain/execution/take_profit.py backend/tests/test_take_profit_state.py
git commit -m "feat: calculate aggregate trailing take profit"
```

### Task 7: 实现预算和 MMR 风险策略

**Files:**
- Create: `backend/app/domain/execution/risk.py`
- Test: `backend/tests/test_risk_policy.py`

- [x] **Step 1: 写所有 MMR 边界和预算缓冲测试**

```python
import pytest
from decimal import Decimal as D

from app.domain.execution.risk import MmrAction, evaluate_budget, evaluate_mmr


@pytest.mark.parametrize(("mmr", "action"), [
    ("251", MmrAction.NORMAL),
    ("250", MmrAction.WARN),
    ("200", MmrAction.STOP_ADDS),
    ("150", MmrAction.PAUSE),
    ("120", MmrAction.CRITICAL),
])
def test_mmr_boundaries(mmr, action):
    assert evaluate_mmr(D(mmr)) is action


def test_budget_reserves_fee_and_twenty_percent_buffer():
    result = evaluate_budget(
        equity=D("300"), budget_rate=D("70"), current_margin=D("190"),
        next_margin=D("10"), estimated_fee=D("1"), buffer_rate=D("20"),
    )
    assert result.budget == D("210")
    assert result.required == D("203.2")
    assert result.allowed is True
```

- [x] **Step 2: 运行测试确认模块缺失**

Run: `cd backend && python3 -m pytest tests/test_risk_policy.py -q`

Expected: FAIL。

- [x] **Step 3: 实现风险决策值对象**

```python
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum


class MmrAction(str, Enum):
    NORMAL = "normal"
    WARN = "warn"
    STOP_ADDS = "stop_adds"
    PAUSE = "pause"
    CRITICAL = "critical"


@dataclass(frozen=True)
class BudgetDecision:
    allowed: bool
    budget: Decimal
    required: Decimal


def evaluate_mmr(mmr: Decimal) -> MmrAction:
    if mmr <= 0:
        raise ValueError("mmr must be positive")
    if mmr <= Decimal("120"):
        return MmrAction.CRITICAL
    if mmr <= Decimal("150"):
        return MmrAction.PAUSE
    if mmr <= Decimal("200"):
        return MmrAction.STOP_ADDS
    if mmr <= Decimal("250"):
        return MmrAction.WARN
    return MmrAction.NORMAL


def evaluate_budget(equity, budget_rate, current_margin, next_margin, estimated_fee, buffer_rate):
    if equity <= 0 or not Decimal("0") < budget_rate <= Decimal("100"):
        raise ValueError("invalid budget configuration")
    if min(current_margin, next_margin, estimated_fee, buffer_rate) < 0:
        raise ValueError("budget amounts cannot be negative")
    budget = equity * budget_rate / Decimal("100")
    incremental = (next_margin + estimated_fee) * (Decimal("1") + buffer_rate / Decimal("100"))
    required = current_margin + incremental
    return BudgetDecision(required <= budget, budget, required)
```

- [x] **Step 4: 添加非法值和刚好等于预算测试**

Run: `cd backend && python3 -m pytest tests/test_risk_policy.py -q`

Expected: PASS。

- [x] **Step 5: 提交风险策略**

```bash
git add backend/app/domain/execution/risk.py backend/tests/test_risk_policy.py
git commit -m "feat: enforce execution risk thresholds"
```

### Task 8: 实现幂等仓储和单 worker 租约

**Files:**
- Create: `backend/app/services/execution_repository.py`
- Test: `backend/tests/test_execution_repository.py`

- [x] **Step 1: 写幂等 intent、实际成交批次和租约测试**

```python
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from app.models import ManagedOrder
from app.services.execution_repository import ExecutionRepository


class ManualClock:
    def __init__(self):
        self.value = datetime(2026, 8, 7, tzinfo=timezone.utc)

    def __call__(self):
        return self.value

    def advance(self, *, seconds):
        self.value += timedelta(seconds=seconds)


@pytest.fixture
def frozen_clock():
    return ManualClock()


@pytest.fixture
def repository(database, frozen_clock):
    return ExecutionRepository(database, clock=frozen_clock)


@pytest.fixture
def managed_order(database, strategy_run, side_cycle):
    with database.session() as session:
        order = ManagedOrder(
            run_id=strategy_run.id,
            side_cycle_id=side_cycle.id,
            side="long",
            source_namespace=strategy_run.source_namespace,
            purpose="initial",
            client_tag="t-q_repo_l_i_1",
            status="filled",
            requested_quantity=Decimal("3"),
        )
        session.add(order)
        session.commit()
        return order


def test_prepare_intent_returns_existing_row_for_same_key(repository, strategy_run):
    first = repository.prepare_intent(strategy_run.id, "long", "create_initial", "run-1-long-initial-1", {"quantity": "2"})
    second = repository.prepare_intent(strategy_run.id, "long", "create_initial", "run-1-long-initial-1", {"quantity": "2"})
    assert first.id == second.id


def test_record_fill_is_idempotent_by_gate_trade_id(repository, side_cycle, managed_order):
    occurred_at = datetime(2026, 8, 7, 12, 0, tzinfo=timezone.utc)
    first = repository.record_fill(side_cycle.id, managed_order.id, "1", layer_no=0, quantity=Decimal("1"), price=Decimal("100"), fee=Decimal("0.01"), occurred_at=occurred_at)
    second = repository.record_fill(side_cycle.id, managed_order.id, "1", layer_no=0, quantity=Decimal("1"), price=Decimal("100"), fee=Decimal("0.01"), occurred_at=occurred_at)
    assert first.id == second.id
    batch = repository.batch_for_order(managed_order.id)
    assert batch.original_quantity == batch.remaining_quantity == Decimal("1")


def test_second_trade_increments_batch_and_weighted_price(repository, side_cycle, managed_order):
    first_time = datetime(2026, 8, 7, 12, 0, tzinfo=timezone.utc)
    second_time = first_time + timedelta(seconds=1)
    repository.record_fill(side_cycle.id, managed_order.id, "1", 0, Decimal("1"), Decimal("100"), Decimal("0.01"), occurred_at=first_time)
    repository.record_fill(side_cycle.id, managed_order.id, "2", 0, Decimal("2"), Decimal("103"), Decimal("0.02"), occurred_at=second_time)
    batch = repository.batch_for_order(managed_order.id)
    assert batch.original_quantity == batch.remaining_quantity == Decimal("3")
    assert batch.average_price == Decimal("102")


def test_only_one_unexpired_worker_can_hold_lease(repository, frozen_clock):
    assert repository.acquire_lease("execution", "worker-a", ttl_seconds=10)
    assert not repository.acquire_lease("execution", "worker-b", ttl_seconds=10)
    frozen_clock.advance(seconds=11)
    assert repository.acquire_lease("execution", "worker-b", ttl_seconds=10)
```

- [x] **Step 2: 运行测试确认仓储缺失**

Run: `cd backend && python3 -m pytest tests/test_execution_repository.py -q`

Expected: FAIL。

- [x] **Step 3: 实现确定性 JSON 和幂等写入**

仓储构造函数接收 `Database` 和可注入 UTC clock。所有 payload 使用：

```python
json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
```

`prepare_intent()` 先按唯一 `idempotency_key` 查询；存在时必须比较 `run_id`、`side`、`kind` 和规范化 payload，完全一致才返回，冲突则抛 `IdempotencyConflict`。

`record_fill()` 以可信 `source_namespace` 与 Gate 正整数 `gate_trade_id` 的组合唯一定位。重复事件的订单、层号、数量、价格、手续费和带时区 `occurred_at` 完全一致时直接返回已有成交；同一命名空间和 trade ID 内容不同必须抛 `FillConflict`。首次成交为该订单创建一个 `VirtualBatch`，后续不同 trade ID 按成交数量增加 `original_quantity` 和 `remaining_quantity`，并用逐笔成交重新计算加权均价。

- [x] **Step 4: 用条件更新实现租约**

租约获取语义固定为：

```text
不存在 -> 插入
holder_id 相同 -> 续租
expires_at <= now -> 新 holder 接管
其他情况 -> 返回 False
```

SQLite 使用 `BEGIN IMMEDIATE` 或带行数检查的 `UPDATE ... WHERE expires_at <= :now OR holder_id = :holder`，捕获唯一键竞争后重新读取，不能先读后无条件写。

- [x] **Step 5: 实现 run/side/batch 事务方法**

至少提供并测试以下接口：

```python
create_run(strategy_id, api_connection_id, environment, config_snapshot, *, source_namespace) -> StrategyRun
create_side_cycle(run_id, side, cycle_no) -> SideCycle
prepare_intent(run_id, side, kind, idempotency_key, payload) -> ExecutionIntent
mark_intent_submitted(intent_id, gate_order_id) -> ExecutionIntent
record_fill(side_cycle_id, managed_order_id, gate_trade_id, layer_no, quantity, price, fee, *, occurred_at) -> ExecutionFill
batch_for_order(managed_order_id) -> VirtualBatch
allocate_batch_exit(side_cycle_id, managed_order_id, filled_quantity) -> tuple[VirtualBatch, ...]
acquire_lease(name, holder_id, ttl_seconds) -> bool
renew_lease(name, holder_id, ttl_seconds) -> bool
release_lease(name, holder_id) -> bool
```

运行实例必须显式提供可信成交命名空间，例如：

```python
run = repository.create_run(
    strategy.id,
    connection.id,
    "testnet",
    config_snapshot,
    source_namespace="testnet.gate.account-1.usdt",
)
```

每个公开方法自带完整事务，失败回滚；领域计算失败时不能留下半条 intent、孤立成交或半次批次数量变更。`record_fill()` 必须在同一事务中写 `ExecutionFill`、更新 `ManagedOrder` 累计值和更新 `VirtualBatch`。

- [x] **Step 6: 运行仓储与全量后端测试**

Run: `cd backend && python3 -m pytest tests/test_execution_repository.py -q`

Expected: PASS。

Run: `cd backend && python3 -m pytest tests -q`

Expected: 所有既有和新增测试 PASS。

- [x] **Step 7: 提交执行仓储**

```bash
git add backend/app/services/execution_repository.py backend/tests/test_execution_repository.py
git commit -m "feat: add idempotent execution repository"
```

### Task 9: 完成本阶段文档和验证门槛

**Files:**
- Modify: `README.md`
- Modify: `backend/tests/test_execution_migrations.py`
- Modify: `docs/superpowers/plans/2026-08-07-gate-execution-domain-foundation.md`

- [x] **Step 1: 更新 README 的当前能力边界**

写明本阶段增加的是“执行状态基础和纯算法”，仍未启用 Gate 写操作。升级手册必须使用 `sqlite3.Connection.backup()` 捕获 WAL 中已提交事务，备份文件采用 `0600` 权限，并在升级前完成 `PRAGMA integrity_check`、实际打开、恢复演练和异地副本确认。所有真实升级只允许调用 `Database(Settings().database_url).migrate()` 受保护入口；禁止用裸 `alembic upgrade` 绕过一期旧库 stamp 和冻结结构校验。Docker 命名卷环境必须先停止所有 writer，且不能在未验证备份时执行 `docker compose down -v`。

- [x] **Step 2: 运行最终静态与数据库验证**

```bash
cd backend
python3 -m py_compile $(find app tests -name '*.py' -type f)
python3 -m pytest tests -q
VERIFY_DB=$(mktemp --suffix=.db)
APP_MASTER_KEY=$(python3 -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())') \
DATABASE_URL="sqlite:///$VERIFY_DB" python3 -c 'from app.core.config import Settings; from app.core.database import Database; settings = Settings(); Database(settings.database_url).migrate()'
DATABASE_URL="sqlite:///$VERIFY_DB" alembic current
DATABASE_URL="sqlite:///$VERIFY_DB" alembic check
python3 -m pytest tests/test_execution_migrations.py -q \
  -k 'sqlite_online_backup or documented_settings_migration_command or migrate_stamps_complete_legacy_database'
```

Expected:

- Python 编译成功。
- 全量后端测试通过。
- Alembic current 为 `20260807_01`。
- Alembic check 输出没有新的 upgrade operations。
- WAL 在线备份包含未 checkpoint 的已提交数据，且未 stamp 的完整一期数据库通过受保护入口完成 stamp、保留数据并升级。

这里的 `alembic current` 和 `alembic check` 只对临时空库执行只读版本/漂移核对，不承担升级；前一条 `Database.migrate()` 才是唯一升级入口。这些命令不是用户数据库升级操作手册，真实升级必须按 README 的备份、恢复演练和受保护迁移流程执行。

- [x] **Step 3: 执行敏感信息和迁移自审**

```bash
git diff --check
rg -n -e 'T[B]D' -e 'T[O]DO' -e 'F[I]XME' backend README.md docs/superpowers/plans/2026-08-07-gate-execution-domain-foundation.md
rg -n --hidden --glob '!.git/**' --glob '!node_modules/**' --glob '!dist/**' \
  --pcre2 '(?i)(?:api[_-]?(?:key|secret)|pushplus[_-]?token|root[_-]?password)\s*[:=]\s*[\x22\x27]?[A-Za-z0-9+/_=-]{24,}' \
  backend frontend README.md compose.yaml docs/superpowers/plans/2026-08-07-gate-execution-domain-foundation.md
rg -n --hidden --glob '!.git/**' --glob '!node_modules/**' --glob '!dist/**' --glob '!package-lock.json' \
  --pcre2 '\b(?:[0-9a-fA-F]{32}|[0-9a-fA-F]{64})\b' \
  backend frontend README.md compose.yaml docs/superpowers/plans/2026-08-07-gate-execution-domain-foundation.md
```

Expected: `git diff --check` 和未完成标记扫描无输出；两条凭据形态扫描也无输出并以“无匹配”状态结束。凭据扫描只匹配赋值后的长凭据形态或独立的 32/64 位十六进制值，避免把 `API Key`、`Secret`、`Token` 等文档术语本身误报为泄漏。测试 fixture 只能使用生成值或明显的占位字符串。

- [x] **Step 4: 提交阶段文档**

```bash
git add README.md backend/tests/test_execution_migrations.py docs/superpowers/plans/2026-08-07-gate-execution-domain-foundation.md
git commit -m "docs: harden database upgrade runbook"
```

- [x] **Step 5: 建立下一阶段计划入口**

下一份计划必须从本阶段的 `StrategyRun`、`SideCycle`、`ManagedOrder`、`ExecutionFill`、`ExecutionIntent`、`VirtualBatch` 和 worker 租约接口继续，不得绕过仓储直接在 Gate 适配器里写 ORM。下一阶段首先实现交易权限连接与 Gate TestNet REST 订单生命周期，然后实现 WebSocket、撤旧挂新协调、恢复和风控。

## 本计划对设计的覆盖与延期

本计划覆盖设计第 2、3、5、6、8、10 节中的纯计算、持久状态、幂等基础和预算/MMR 决策，并覆盖第 11 节的单 worker 租约与 SQLite WAL 基础。

以下内容明确延期到后续计划，不属于本计划完成条件：

- Gate 交易权限 API Key 校验、双向/全仓模式和杠杆设置。
- Gate REST 普通单、条件单、查询、撤销及 WebSocket。
- 每秒撤旧挂新、成交结算、恢复、自动暂停和紧急平仓。
- 启动/暂停/停止/紧急停止 API 与运行页面。
- PushPlus 数据表、发送器、设置页面和 worker 心跳告警。
- Docker worker 容器、正式盘开关和 TestNet 24 小时验收。

这些延期项已经在总设计中冻结，后续计划只能实现，不得改变其语义。

## 2026-08-08 最终验证记录

- `python3 -m py_compile ...` 与 `python3 -m compileall -q app alembic`：通过。
- 后端全量：`743 passed`；仅保留 1 条既有 Starlette/httpx 弃用警告。3 项运维回归覆盖未 checkpoint WAL 在线备份、未 stamp legacy 库受保护升级，以及本地/Compose 恢复演练、异地逐字节核对、`status=ready` 和安全入口顺序约束。
- 前端：4 个测试文件、`12 passed`；TypeScript 与 Vite 生产构建通过，1607 个模块完成转换。
- `docker compose --env-file .env.example config --quiet`：通过。
- 临时 SQLite 从空库通过受保护的 `Database.migrate()` 升级：成功；只读 `alembic current` 为 `20260807_01 (head)`；只读 `alembic check` 为 `No new upgrade operations detected.`；七张执行表全部存在。
- 凭据赋值形态扫描和独立 32/64 位十六进制值扫描：均无匹配；未写入真实 Token、Secret、服务器密码或 IP。
- 验证只使用临时数据库，没有读取或修改仓库外的用户业务数据库，也没有发起 Gate 请求或部署。
