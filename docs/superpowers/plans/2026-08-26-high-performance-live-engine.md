# 高性能实盘行情与执行引擎实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 将公共行情热路径改为全速内存计算、依赖索引和事件驱动持久化，在不改变交易规则的前提下降低 CPU 并消除保活饿死。

**Architecture:** Gate 公共行情先进入无数据库 I/O 的内存热路径，逐 tick 执行 O(1) 阈值和跨币种盈亏更新；完整策略计算只在触发候选或 100 毫秒安全复核时运行。私有事件保持无损 FIFO，Python 继续拥有幂等订单写入和恢复，Rust 只在明确性能门槛未达标时作为无交易权限的公共行情侧车。

**Tech Stack:** Python 3.12、asyncio、SQLAlchemy、SQLite WAL、pytest、Docker Compose；条件式 Rust 阶段使用 Tokio、tokio-tungstenite、serde、serde_json。

**Spec:** `docs/superpowers/specs/2026-08-26-high-performance-live-engine-design.md`

## Global Constraints

- Gate 私有订单、成交和仓位事件逐条按序处理，任何覆盖或丢失都必须暂停整个策略组。
- 普通公共行情 tick 不得访问 SQLite 或调用 Gate REST。
- 触发候选报价接收年龄不得超过 200 毫秒，且必须携带配置与仓位版本。
- Gate POST 前必须先持久化幂等意图；该事务边界不得迁移到 Rust。
- 补仓、止盈、目标选择、聚合比例、张数换算和成交分配规则保持不变。
- 四币种 30 分钟平均 CPU 验收上限为 25%；2 倍回放 p99 候选延迟上限为 100 毫秒。

---

### Task 1: 建立可重复的行情负载基线

**Files:**
- Create: `backend/app/services/market_replay.py`
- Create: `backend/tests/fixtures/live_group_market_capture.ndjson`
- Create: `backend/tests/test_market_replay.py`
- Modify: `backend/app/services/gate_stream_protocol.py`

**Interfaces:**
- Produces: `ReplayEvent(raw: str, received_offset_ms: int)` and `replay_events(path: Path, speed: Decimal) -> AsyncIterator[str]`。
- Produces: 捕获文件仅保留公开频道并将价格按固定比例归一化，不包含 API Key、用户 ID、订单 ID 或账户字段。

- [ ] **Step 1: 写失败测试，证明回放保持顺序并支持 2 倍速**

```python
@pytest.mark.asyncio
async def test_replay_preserves_order_and_scales_offsets(tmp_path):
    path = tmp_path / "capture.ndjson"
    path.write_text(
        '{"received_offset_ms":0,"raw":"a"}\n'
        '{"received_offset_ms":40,"raw":"b"}\n',
        encoding="utf-8",
    )
    rows = [item async for item in replay_events(path, Decimal("2"))]
    assert [item.raw for item in rows] == ["a", "b"]
    assert [item.replay_offset_ms for item in rows] == [0, 20]
```

- [ ] **Step 2: 运行测试并确认因 `replay_events` 不存在而失败**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_market_replay.py -q`

Expected: FAIL with an import error for `replay_events`.

- [ ] **Step 3: 实现严格 NDJSON 解析、非负偏移校验和 Decimal 速度缩放**

```python
@dataclass(frozen=True, slots=True)
class ReplayEvent:
    raw: str
    replay_offset_ms: int


async def replay_events(path: Path, speed: Decimal) -> AsyncIterator[ReplayEvent]:
    if speed <= 0:
        raise ValueError("replay speed must be positive")
    previous = -1
    for line in path.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        offset = int(row["received_offset_ms"])
        if offset < previous:
            raise ValueError("capture offsets are not monotonic")
        previous = offset
        yield ReplayEvent(str(row["raw"]), int(Decimal(offset) / speed))
```

- [ ] **Step 4: 用脱敏公开消息生成 60 秒固定回放，并断言不含私有频道**

```python
def test_capture_fixture_is_public_and_secret_free():
    text = CAPTURE.read_text(encoding="utf-8")
    assert "futures.orders" not in text
    assert "futures.usertrades" not in text
    assert "futures.positions" not in text
    assert "api_key" not in text.lower()
```

- [ ] **Step 5: 运行测试并提交**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_market_replay.py backend/tests/test_gate_stream_protocol.py -q`

```bash
git add backend/app/services/market_replay.py backend/tests/fixtures/live_group_market_capture.ndjson backend/tests/test_market_replay.py backend/app/services/gate_stream_protocol.py
git commit -m "test: add reproducible live market replay"
```

### Task 2: 分离网络断线与回调失败

**Files:**
- Modify: `backend/app/services/gate_stream_client.py`
- Test: `backend/tests/test_gate_stream_client.py`
- Modify: `backend/app/services/live_group_runtime.py`
- Test: `backend/tests/test_live_group_runtime.py`

**Interfaces:**
- Produces: `_invoke_callback(callback, *args) -> Awaitable[None]`，同步或异步回调异常统一变为 `GateStreamFailure("STREAM_CALLBACK")`。
- Preserves: `ConnectionClosed`、`OSError` 和接收超时仍映射为网络类稳定错误码。

- [ ] **Step 1: 写同步和异步回调异常的失败测试**

```python
@pytest.mark.asyncio
@pytest.mark.parametrize("async_callback", [False, True])
async def test_callback_exception_is_not_reported_as_disconnect(async_callback):
    def fail_sync(_event):
        raise RuntimeError("internal detail")

    async def fail_async(_event):
        raise RuntimeError("internal detail")

    client, _ = _client(FakeSocket(_acks() + [trade_message()]))
    with pytest.raises(GateStreamFailure) as caught:
        await _observe(
            client,
            asyncio.Event(),
            on_event=fail_async if async_callback else fail_sync,
        )
    assert caught.value.code == "STREAM_CALLBACK"
    assert "internal detail" not in str(caught.value)
```

- [ ] **Step 2: 运行测试并确认当前错误码为 `STREAM_DISCONNECTED`**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_gate_stream_client.py -k callback_exception -q`

- [ ] **Step 3: 实现单一回调调用边界并替换三处直接调用**

```python
async def _invoke_callback(callback, *args) -> None:
    try:
        result = callback(*args)
        if inspect.isawaitable(result):
            result = await result
        if result is not None:
            raise RuntimeError("callback returned a value")
    except asyncio.CancelledError:
        raise
    except GateStreamFailure:
        raise
    except Exception:
        raise GateStreamFailure("STREAM_CALLBACK") from None
```

- [ ] **Step 4: 验证通知正文使用分类后的安全错误码**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_gate_stream_client.py backend/tests/test_live_group_runtime.py -q`

- [ ] **Step 5: 提交**

```bash
git add backend/app/services/gate_stream_client.py backend/app/services/live_group_runtime.py backend/tests/test_gate_stream_client.py backend/tests/test_live_group_runtime.py
git commit -m "fix: distinguish stream callbacks from disconnects"
```

### Task 3: 每个报价序列只刷新一次聚合协调器

**Files:**
- Create: `backend/app/services/group_market_frame.py`
- Modify: `backend/app/services/live_group_runtime.py`
- Test: `backend/tests/test_live_group_runtime.py`
- Create: `backend/tests/test_group_market_frame.py`

**Interfaces:**
- Produces: `GroupMarketFrame(sequence: int, groups: tuple[CrossSymbolAggregateGroup, ...], blocked_before: frozenset[int], blocked_after: frozenset[int])`。
- Produces: `GroupMarketFrameCache.for_quote(quote: ExecutableQuote) -> GroupMarketFrame`；同一 `quote.sequence` 至多调用一次 `coordinator.refresh()`。

- [ ] **Step 1: 写失败测试，两个币种执行器消费同一报价时只刷新一次**

```python
def test_frame_cache_refreshes_once_per_quote_sequence():
    coordinator = CountingCoordinator()
    cache = GroupMarketFrameCache(coordinator)
    first = cache.for_quote(quote(sequence=9))
    second = cache.for_quote(quote(sequence=9))
    assert first is second
    assert coordinator.refresh_count == 1
```

- [ ] **Step 2: 运行测试并确认类型尚不存在**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_group_market_frame.py -q`

- [ ] **Step 3: 实现序列单调校验和帧缓存**

```python
class GroupMarketFrameCache:
    def for_quote(self, quote: ExecutableQuote) -> GroupMarketFrame:
        if quote.sequence < self._sequence:
            raise MarketDataUnavailable("quote sequence moved backwards")
        if quote.sequence != self._sequence:
            before = self._coordinator.active_source_batch_ids()
            groups = self._coordinator.refresh()
            after = self._coordinator.active_source_batch_ids()
            self._frame = GroupMarketFrame(quote.sequence, groups, before, after)
            self._sequence = quote.sequence
        return self._frame
```

- [ ] **Step 4: 修改 `decide` 与 `cross_change` 共享同一帧，并保留刷新前后锁集合并集**

```python
frame = frame_cache.for_quote(quote)
await worker.step_group_quote(
    active_run,
    quote,
    blocked_source_batch_ids=frame.blocked_before | frame.blocked_after,
    blocked_cycle_sides=coordinator.locked_cycle_sides(active_run.id),
    ...,
)
```

- [ ] **Step 5: 运行相关测试并提交**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_group_market_frame.py backend/tests/test_live_group_runtime.py backend/tests/test_live_group_worker.py -q`

```bash
git add backend/app/services/group_market_frame.py backend/app/services/live_group_runtime.py backend/tests/test_group_market_frame.py backend/tests/test_live_group_runtime.py
git commit -m "perf: refresh group state once per quote"
```

### Task 4: 建立合约到聚合组的依赖索引

**Files:**
- Create: `backend/app/services/cross_symbol_price_index.py`
- Modify: `backend/app/services/group_market_frame.py`
- Modify: `backend/app/services/live_group_runtime.py`
- Test: `backend/tests/test_cross_symbol_price_index.py`
- Test: `backend/tests/test_live_group_runtime.py`

**Interfaces:**
- Produces: `CrossSymbolPriceIndex.replace(groups) -> None`。
- Produces: `CrossSymbolPriceIndex.affected(contract: str) -> tuple[CrossSymbolAggregateGroup, ...]`。
- Produces: `CrossSymbolLinearPnl.advance(contract: str, close_price: Decimal) -> tuple[AggregateMetric, ...]`，不访问数据库。

- [ ] **Step 1: 写失败测试，BNB 报价不唤醒 RKLB 聚合组**

```python
def test_dependency_index_returns_only_groups_touched_by_contract():
    index = CrossSymbolPriceIndex()
    index.replace((group(1, "BNB_USDT", "SOXL_USDT"), group(2, "RKLB_USDT", "SOXL_USDT")))
    assert [item.id for item in index.affected("BNB_USDT")] == [1]
    assert [item.id for item in index.affected("SOXL_USDT")] == [1, 2]
```

- [ ] **Step 2: 运行测试并确认索引尚不存在**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_cross_symbol_price_index.py -q`

- [ ] **Step 3: 实现不可重复 ID 校验和双向依赖表**

```python
def replace(self, groups):
    by_contract: dict[str, list[CrossSymbolAggregateGroup]] = defaultdict(list)
    seen: set[int] = set()
    for group in groups:
        if group.id in seen:
            raise ValueError("aggregate group is duplicated")
        seen.add(group.id)
        by_contract[group.source_contract].append(group)
        if group.target_contract != group.source_contract:
            by_contract[group.target_contract].append(group)
    self._by_contract = {
        key: tuple(sorted(value, key=lambda item: item.id))
        for key, value in by_contract.items()
    }
```

- [ ] **Step 4: 将跨币种回调改为只遍历 `affected(quote.contract)`，并按 owner 分派**

```python
for aggregate in price_index.affected(quote.contract):
    executor = cross_executors.get(aggregate.owner_symbol_id)
    if executor is not None:
        await executor.on_market_change(aggregate.id, aggregate.source_run_id)
```

- [ ] **Step 5: 运行测试并提交**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_cross_symbol_price_index.py backend/tests/test_live_group_runtime.py backend/tests/test_group_cross_symbol_coordinator.py -q`

```bash
git add backend/app/services/cross_symbol_price_index.py backend/app/services/group_market_frame.py backend/app/services/live_group_runtime.py backend/tests/test_cross_symbol_price_index.py backend/tests/test_live_group_runtime.py
git commit -m "perf: route quotes through aggregate dependencies"
```

### Task 5: 公私行情独立无损 FIFO 与背压

**Files:**
- Create: `backend/app/services/market_event_pump.py`
- Modify: `backend/app/services/live_group_worker.py`
- Modify: `backend/app/services/live_market_hub.py`
- Test: `backend/tests/test_market_event_pump.py`
- Test: `backend/tests/test_live_group_worker.py`

**Interfaces:**
- Produces: `MarketEventPump.offer(event: GateStreamEvent) -> Awaitable[None]`。
- Produces: `MarketEventPump.next_private() -> Awaitable[GateStreamEvent]`，严格 FIFO。
- Produces: `MarketEventPump.next_public() -> Awaitable[GateStreamEvent]`，严格 FIFO，保留跨阈值后立即回撤的 tick。
- Produces: `MarketEventBackpressure("PRIVATE_EVENT_BACKPRESSURE" | "PUBLIC_EVENT_BACKPRESSURE")`。

- [ ] **Step 1: 写失败测试，公共跨阈值/回撤和私有事件均不丢失**

```python
@pytest.mark.asyncio
async def test_pump_preserves_public_cross_and_revert_and_private_fifo():
    pump = MarketEventPump(private_capacity=2)
    await pump.offer(trade("SOXL_USDT", sequence=1))
    await pump.offer(trade("SOXL_USDT", sequence=2))
    await pump.offer(private("order-1"))
    await pump.offer(private("order-2"))
    assert [(await pump.next_public()).identifier for _ in range(2)] == ["1", "2"]
    assert (await pump.next_private()).identifier == "order-1"
    assert (await pump.next_private()).identifier == "order-2"
```

- [ ] **Step 2: 写失败测试，私有队列满时返回安全错误而不是覆盖**

```python
@pytest.mark.asyncio
async def test_private_overflow_is_fail_closed():
    pump = MarketEventPump(private_capacity=1)
    await pump.offer(private("order-1"))
    with pytest.raises(MarketEventBackpressure, match="PRIVATE_EVENT_BACKPRESSURE"):
        await pump.offer(private("order-2"))
```

- [ ] **Step 3: 运行测试并确认类型尚不存在**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_market_event_pump.py -q`

- [ ] **Step 4: 实现公私有界 FIFO，并在组 Worker 中监督两个消费者**

```python
async def offer(self, event: GateStreamEvent) -> None:
    if event.kind == "private":
        try:
            self._private.put_nowait(event)
        except asyncio.QueueFull:
            raise MarketEventBackpressure("PRIVATE_EVENT_BACKPRESSURE") from None
        return
    try:
        self._public.put_nowait(event)
    except asyncio.QueueFull:
        raise MarketEventBackpressure("PUBLIC_EVENT_BACKPRESSURE") from None
```

- [ ] **Step 5: 运行队列、组 Worker 和市场 Hub 测试并提交**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_market_event_pump.py backend/tests/test_live_group_worker.py backend/tests/test_live_market_hub.py -q`

```bash
git add backend/app/services/market_event_pump.py backend/app/services/live_group_worker.py backend/app/services/live_market_hub.py backend/tests/test_market_event_pump.py backend/tests/test_live_group_worker.py
git commit -m "perf: separate public coalescing from private fifo"
```

### Task 6: 将逐 tick 聚合盈亏改为纯内存线性计算

**Files:**
- Modify: `backend/app/services/cross_symbol_price_index.py`
- Modify: `backend/app/services/cross_symbol_executor.py`
- Modify: `backend/app/services/group_aggregation_repository.py`
- Create: `backend/app/services/aggregate_metric_checkpoint.py`
- Test: `backend/tests/test_cross_symbol_price_index.py`
- Test: `backend/tests/test_cross_symbol_executor.py`
- Create: `backend/tests/test_aggregate_metric_checkpoint.py`

**Interfaces:**
- Produces: `LinearAggregateFormula.from_group(group) -> LinearAggregateFormula`。
- Produces: `LinearAggregateFormula.evaluate(source_close: Decimal, target_close: Decimal) -> AggregateMetric`。
- Produces: `AggregateMetricCheckpoint.offer(metric) -> None` and `flush_due(now) -> int`；同组普通指标最多每秒写一次。
- Preserves: 达到激活/回撤阈值时仍先调用 repository 的版本化冻结操作，再提交任何 Gate 请求。

- [ ] **Step 1: 写手算字面量测试，证明线性公式与现有收益函数一致**

```python
def test_linear_formula_matches_hand_calculated_two_leg_pnl():
    formula = LinearAggregateFormula(
        source_coefficient=Decimal("-0.2"),
        target_coefficient=Decimal("0.1"),
        constant_term=Decimal("10"),
        source_notional=Decimal("20"),
    )
    metric = formula.evaluate(Decimal("90"), Decimal("80"))
    assert metric.combined_pnl_usdt == Decimal("0")
    assert metric.rate == Decimal("0")
```

- [ ] **Step 2: 写失败测试，100 个普通 tick 只产生一次到期 checkpoint**

```python
def test_checkpoint_coalesces_rebuildable_metrics_per_second():
    sink = CapturingMetricSink()
    checkpoint = AggregateMetricCheckpoint(sink=sink, interval=timedelta(seconds=1))
    for sequence in range(100):
        checkpoint.offer(metric(group_id=7, sequence=sequence))
    assert checkpoint.flush_due(NOW + timedelta(milliseconds=999)) == 0
    assert checkpoint.flush_due(NOW + timedelta(seconds=1)) == 1
    assert sink.rows[0].sequence == 99
```

- [ ] **Step 3: 运行测试并确认新接口不存在**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_cross_symbol_price_index.py backend/tests/test_aggregate_metric_checkpoint.py -q`

- [ ] **Step 4: 实现预计算系数、依赖更新和一秒 checkpoint；触发冻结仍立即持久化**

```python
combined = (
    self.source_coefficient * source_close
    + self.target_coefficient * target_close
    + self.constant_term
)
return AggregateMetric(
    group_id=self.group_id,
    combined_pnl_usdt=combined,
    rate=combined / self.source_notional,
    quote_sequence=max(source_sequence, target_sequence),
)
```

- [ ] **Step 5: 运行聚合域、执行器、仓储和迁移测试并提交**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_cross_symbol_price_index.py backend/tests/test_cross_symbol_executor.py backend/tests/test_aggregate_metric_checkpoint.py backend/tests/test_group_aggregation_repository.py backend/tests/test_execution_migrations.py -q`

```bash
git add backend/app/services/cross_symbol_price_index.py backend/app/services/cross_symbol_executor.py backend/app/services/group_aggregation_repository.py backend/app/services/aggregate_metric_checkpoint.py backend/tests/test_cross_symbol_price_index.py backend/tests/test_cross_symbol_executor.py backend/tests/test_aggregate_metric_checkpoint.py
git commit -m "perf: calculate aggregate pnl in memory"
```

### Task 7: 加入候选复核、性能门和实盘灰度

**Files:**
- Create: `backend/app/services/trigger_candidate.py`
- Modify: `backend/app/services/live_symbol_executor.py`
- Modify: `backend/app/services/live_group_runtime.py`
- Create: `backend/app/cli/market_replay_benchmark.py`
- Create: `backend/tests/test_trigger_candidate.py`
- Create: `backend/tests/test_market_replay_benchmark.py`
- Modify: `README.md`

**Interfaces:**
- Produces: `TriggerCandidate(kind, contract, quote_sequence, received_at, config_version, position_version, identity)`。
- Produces: `validate_candidate(candidate, state, now) -> None`，超过 200 毫秒、版本不一致或序列回退时抛 `StaleTriggerCandidate`。
- Produces: CLI 输出 JSON：`events`, `candidates`, `p50_ms`, `p99_ms`, `max_ms`, `cpu_seconds`。

- [ ] **Step 1: 写失败测试覆盖过期、配置版本变化、仓位版本变化和序列回退**

```python
@pytest.mark.parametrize(
    "mutation",
    ["expired", "config_changed", "position_changed", "sequence_regressed"],
)
def test_candidate_validation_fails_closed(mutation):
    candidate, state, now = valid_case()
    candidate, state, now = mutate_case(mutation, candidate, state, now)
    with pytest.raises(StaleTriggerCandidate):
        validate_candidate(candidate, state, now)
```

- [ ] **Step 2: 运行测试并确认复核接口不存在**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_trigger_candidate.py -q`

- [ ] **Step 3: 实现复核并将其放在 repository-first Gate 写入之前**

```python
validate_candidate(candidate, state, datetime.now(timezone.utc))
prepared = repository.prepare_ordinary_order_create(...)
result = await reconciler.submit_ordinary_create(prepared.request)
```

- [ ] **Step 4: 实现 2 倍回放 CLI，并使超出门槛返回非零退出码**

Run: `PYTHONPATH=backend backend/.venv/Scripts/python.exe -m app.cli.market_replay_benchmark --capture backend/tests/fixtures/live_group_market_capture.ndjson --speed 2 --max-p99-ms 100`

Expected: exit 0 and JSON `p99_ms <= 100`.

- [ ] **Step 5: 运行完整后端测试、回放和 Docker 构建**

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests -q`

Run: `docker compose build api worker`

- [ ] **Step 6: 部署影子模式，观察 30 分钟且不允许下单**

Run on server: `docker compose up -d api worker`

Verify: 平均 CPU `<=25%`、无三类 stream 错误、私有队列深度未超过容量的 25%、本地/Gate 仓位一致。

- [ ] **Step 7: 只启用 SOXL 灰度，验证一轮补仓或止盈生命周期后提交文档**

```bash
git add backend/app/services/trigger_candidate.py backend/app/services/live_symbol_executor.py backend/app/services/live_group_runtime.py backend/app/cli/market_replay_benchmark.py backend/tests/test_trigger_candidate.py backend/tests/test_market_replay_benchmark.py README.md
git commit -m "feat: gate hot path with replay performance checks"
```

### Task 8: 条件式 Rust 公共行情侧车

> 复审补充：组运行时已加入连接代际级执行栅栏。私有流失败会在数据库意图准备、dispatch permit 和 Gate HTTP 发送边界拒绝旧任务；清理连续两次取消仍超时则升级为致命失败并禁止原地重连。对应回归位于 `test_live_group_worker.py`、`test_order_reconciler.py`、`test_gate_futures_orders.py` 与 `test_gate_price_orders.py`。

**Files:**
- Create: `rust/market-hot-path/Cargo.toml`
- Create: `rust/market-hot-path/src/main.rs`
- Create: `rust/market-hot-path/src/protocol.rs`
- Create: `rust/market-hot-path/src/engine.rs`
- Create: `rust/market-hot-path/tests/replay_parity.rs`
- Create: `backend/app/services/rust_market_bridge.py`
- Create: `backend/tests/test_rust_market_bridge.py`
- Modify: `compose.yaml`
- Modify: `.env.example`

**Interfaces:**
- Entry gate: 仅当 Task 7 的 30 分钟平均 CPU `>25%` 或 2 倍回放 p99 `>100ms` 时执行本任务。
- Produces: Unix socket `/run/gate-quant/market-hot-path.sock`。
- Produces: NDJSON `TriggerCandidateV1`，字段为 `version`, `identity`, `contract`, `quote_sequence`, `received_at_unix_ms`, `config_version`, `position_version`, `kind`。
- Constraint: Rust 容器不挂载数据库卷，不配置 Gate API Key/Secret，不具备 Gate 写权限。

- [ ] **Step 1: 写 Rust 回放奇偶测试，读取与 Task 1 相同捕获文件**

```rust
#[test]
fn replay_candidates_match_python_golden_file() {
    let events = load_capture("../../backend/tests/fixtures/live_group_market_capture.ndjson");
    let candidates = Engine::fixture_state().replay(events);
    assert_eq!(candidates, load_golden("tests/fixtures/python-candidates.ndjson"));
}
```

- [ ] **Step 2: 运行测试并确认 crate 尚不存在**

Run: `cargo test --manifest-path rust/market-hot-path/Cargo.toml`

- [ ] **Step 3: 实现只读公共 WS、单调序列、O(1) 依赖索引和候选协议**

```rust
#[derive(Serialize, Deserialize)]
struct TriggerCandidateV1 {
    version: u8,
    identity: String,
    contract: String,
    quote_sequence: u64,
    received_at_unix_ms: i64,
    config_version: u64,
    position_version: u64,
    kind: String,
}
```

- [ ] **Step 4: 写 Python 桥接失败测试，拒绝未知协议、过期候选和序列回退**

```python
@pytest.mark.parametrize("payload", [unknown_version(), expired(), regressed()])
def test_rust_bridge_rejects_unsafe_candidate(payload):
    bridge = RustMarketBridge(now=lambda: NOW)
    with pytest.raises(RustMarketProtocolError):
        bridge.decode(payload)
```

- [ ] **Step 5: 实现 Python 桥接和 Compose 最小权限配置**

```yaml
market-hot-path:
  read_only: true
  tmpfs:
    - /tmp
  volumes:
    - market_hot_path_socket:/run/gate-quant
  environment:
    MARKET_HOT_PATH_MODE: shadow
```

- [ ] **Step 6: 运行 Rust、Python、回放与容器权限验证**

Run: `cargo test --manifest-path rust/market-hot-path/Cargo.toml`

Run: `backend/.venv/Scripts/python.exe -m pytest backend/tests/test_rust_market_bridge.py backend/tests/test_market_replay_benchmark.py -q`

Verify: 容器环境中不存在 `APP_MASTER_KEY`、Gate API Key/Secret 或 `DATABASE_URL`，且未挂载 `/data`。

- [ ] **Step 7: 影子运行 24 小时并比对候选后提交**

Verify: Python 与 Rust 候选身份集合完全一致；没有序列回退、未知协议、丢失候选或超过 100 毫秒的 socket 传输。

```bash
git add rust/market-hot-path backend/app/services/rust_market_bridge.py backend/tests/test_rust_market_bridge.py compose.yaml .env.example
git commit -m "feat: add read-only rust market hot path"
```
