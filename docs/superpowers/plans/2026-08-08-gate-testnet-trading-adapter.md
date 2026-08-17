# Gate TestNet 交易适配器实施计划

> **执行要求：** 使用 TDD 与 subagent-driven development，逐任务完成规格审查、质量审查和主代理独立验证。默认禁止正式盘写操作；本计划的真实写入验收只允许 Gate TestNet、最小下单量，并且必须在所有本地模拟与安全门禁通过后执行。

**目标：** 在现有只读 Gate 客户端与执行仓储之上增加严格隔离的 Gate USDT 永续 TestNet 交易适配器，覆盖交易权限校验、全仓双向模式、杠杆、普通市价单、价格条件市价单、撤单、查询、逐笔成交和恢复所需快照；本阶段不实现每秒策略 worker，也不自动使用保存的凭据发单。

**架构：** `GateTradingClient` 只负责签名 HTTP、协议 DTO 与响应验证，不直接写 ORM；`GateTradingPreflight` 负责只读检查与显式模式设置；所有外部动作仍由扩展后的 `ExecutionRepository` 先持久化 journal/intent 和 `ManagedOrder`、再调用适配器、再持久化结果。任何网络写入前必须先独立提交 durable `dispatching` 状态；崩溃后该状态按“可能已被 Gate 接收”恢复。账户级模式/杠杆动作使用独立账户动作 journal。现有 `GateReadOnlyClient` 保持只读。本阶段严格 TestNet-only：live 写请求无条件拒绝，不提供环境变量或调用参数后门；正式盘只能由后续 24 小时 TestNet 验收计划增加可审计解锁门禁。

**依据：** 已确认设计 `docs/superpowers/specs/2026-08-06-gate-execution-engine-design.md`；Gate 官方 APIv4/OpenAPI SDK中的 futures order、price-triggered order、dual mode、position leverage 与 fill 模型。市场条件单使用最新成交价 `price_type=0`、价格触发 `strategy_type=0`，规则 `1` 表示 `>=`、规则 `2` 表示 `<=`；触发后初始单为 `price="0"`、`tif="ioc"` 的市价单。

---

## Task 1：冻结交易连接用途、账户身份、动作 journal 与数据库迁移

**文件：**

- 修改 `backend/app/models.py`
- 新增 `backend/alembic/versions/20260808_02_trading_connection_purpose.py`
- 修改 `backend/app/core/schema_compat.py`
- 修改 `backend/app/schemas/connections.py`
- 修改 `backend/app/services/connections.py`
- 修改 `backend/app/api/connections.py`
- 修改 `backend/app/main.py`
- 修改 `backend/app/services/execution_repository.py`
- 修改相关测试

**要求：**

- `api_connections` 增加 `purpose` 与 Gate 返回的稳定账户身份（只保存不可逆规范化 ID/哈希，不保存更多资产信息）；purpose 仅允许 `read_only|trading`，历史记录无损回填 `read_only`。
- 新增账户动作 journal（模式、杠杆、预检写动作）或等价持久表，拥有 environment、account identity、settle、contract、kind、idempotency key、payload、状态和 Gate 结果 ID；它不依赖 run。
- `managed_orders` 明确区分 `ordinary|price_triggered`。新增 `gate_price_order_id` 保存条件单父 ID；现有唯一的 `gate_order_id` 统一表示 Gate 普通订单 ID——直接普通单保存自身 ID，条件单触发后保存其 `trade_id` 子普通单 ID。这样所有普通订单共享同一列与 namespace 唯一域，不允许同一普通订单同时绑定到直接单和条件单；绑定子 ID 时不得覆盖父 ID。
- 新增每个 execution source/settle 的 fill watermark（最后完整接纳的 Gate 时间与 trade ID、重叠窗口版本）；repository 提供 begin/commit ingest batch。只有完整分页、所有 fill 校验并幂等落库成功后才在同一事务推进水位；截断、解析冲突或任一 fill 失败时整批回滚且水位不动。
- 扩展 `ExecutionRepository`：创建/绑定 `ManagedOrder`、订单状态转换、intent confirmed/failed/unknown、账户 journal prepare/submitted/confirmed/failed/unknown；所有转换有乐观版本/允许状态表和事务测试。
- intent/journal 状态至少包含 `prepared → dispatching → submitted|confirmed|failed|unknown`。`dispatching` 在 Gate I/O 前独立事务提交；覆盖提交 dispatching 前、提交后调用前、Gate 返回前、Gate 返回后本地提交前的崩溃恢复测试。
- 新 revision 完全自包含，旧 revision 不修改；冻结 validator 注册新 schema。
- 只读连接继续要求 futures read-only；交易连接只允许 futures read-write，必须拒绝提现权限以及任何非 futures 写权限，同时核验 key 启用状态、账户模式和允许合约范围；无法证明最小权限时 fail closed。
- 一期只支持 Gate Classic 账户（`main_keys.mode=1` 及相符 account fixture）；Legacy unified (`mode=2`)、其他 unified、multi-currency、split/dual-plus 与未知模式全部 fail closed。若以后支持其他模式，必须另写协议 fixture 与独立计划。
- API/审计/日志只返回 purpose、状态与掩码，不返回密钥。
- 创建/更新连接全链路传 purpose 并验证 Gate stable `user_id`/account identity。连接一旦被 journal/order/run 引用，environment、purpose、account identity 不可变；轮换 Key/Secret 只能在重新验证后证明仍为同一 Gate 账户。
- 来源命名空间由 `environment + Gate stable account/user identity + settle` 构造，而非 connection ID；同一 Gate 账户的多把 Key 必须落入同一来源和并发域。
- 新增 account/contract 执行租约；受保护 run 状态包括 starting、running、paused、reconciling、error 以及其他仍可能持仓/挂单的状态，不能只查 running。预检与 run 创建必须在租约内原子串联。

## Task 2：抽取安全签名传输层

**文件：**

- 修改 `backend/app/services/gate_client.py`
- 新增/修改 `backend/tests/test_gate_client.py`

**要求：**

- 支持 GET/POST/PUT/DELETE，确定性 JSON bytes 与排序 query；签名 path 必须包含 `/api/v4`。
- 每次写请求签名前先通过 Gate server time 或最近校准值检查时钟偏差，并设置短期 `X-Gate-Exptime`；偏差、过期或无法校准时拒绝写入。
- 只对明确幂等的 GET 自动重试；写请求超时/5xx 不自动重发，由协调层按 client tag 查询。
- Gate 错误只暴露 status、label 与经过长度/字符白名单处理的 message；响应、请求头、Key、Secret、完整 body 不进入异常或日志。
- 写请求的 404/`ORDER_NOT_FOUND`、超时、断连和 5xx 一律保持 `OutcomeUnknown`，不能据此推断“未创建”或允许重建。
- position mode、cross mode 和 leverage 没有 client tag；其写入超时后只能重新查询 account 与 dual long/short position 的可观察字段。所有字段精确达到目标才 confirm；否则 journal 保持 unknown、暂停并禁止自动重发。
- 响应体大小、JSON 深度、字段类型、int64 ID 和 Decimal 文本全部有界且 fail closed。
- 客户端所有权明确：外部注入的 `httpx.AsyncClient` 不由适配器关闭；内部创建的支持 `aclose()`。

## Task 3：实现交易账户预检与模式设置

**文件：**

- 新增 `backend/app/services/gate_trading_client.py`
- 新增 `backend/tests/test_gate_trading_preflight.py`

**要求：**

- 只支持 `settle=usdt` 和 allowlist 合约符号。
- 查询 account、positions、ordinary orders、price-triggered orders、contract。
- 使用当前 Gate `POST /futures/{settle}/set_position_mode` 协议，只接受 `dual`，明确拒绝 `single`、`dual_plus/split` 和未知模式。
- 设置 position mode 前必须分页检查整个 USDT settle 账户无任何持仓、普通单和条件单，而非只查所选合约；任一分页截断即拒绝。
- 全仓双向仓位使用 dual-side 对应端点（包括 `/dual_comp/positions/{contract}/leverage` 或当前官方等价端点）；以 leverage=0 与 `cross_leverage_limit` 设置，并通过 account `position_mode=dual`、两侧 `dual_long/dual_short`、`pos_margin_mode=cross`/官方等价字段和实际杠杆值复核。协议字段缺失或账户启用未支持模式时 fail closed。
- 启动前在 account/contract 执行租约内确认 purpose=trading、environment 匹配、合约 trading、`enable_decimal=false`（一期只支持整数 size）、没有未知仓位/订单、同 Gate 账户同 settle/contract 无任何受保护状态 run。
- live 写操作在本阶段始终抛 `LiveTradingDisabled`，不存在可配置越过路径。

## Task 4：实现普通订单生命周期

**文件：**

- 修改 `backend/app/services/gate_trading_client.py`
- 新增 `backend/tests/test_gate_futures_orders.py`

**要求：**

- 创建市场 IOC：`price="0"`、`tif="ioc"`，size 为整数张数，text 使用已验证 `ClientTag`。
- 明确 dual mode 下 long/short 开仓和平仓 size 符号；所有平仓必须 `reduce_only=true`，禁止因符号错误反向开仓。
- 支持按 Gate order ID 与 client tag 查询、列出 open/finished、取消未完成普通单。
- 请求超时后返回 `OutcomeUnknown`，调用方必须查询，不重试 create。
- create 前必须由 repository 原子创建 `ManagedOrder` 与 intent；submitted/confirmed/failed/unknown 状态转换也只经 repository，适配器和 reconciler 不直接写 ORM。
- DTO 保存字符串 ID，拒绝 JS/Python int 精度假设；状态映射保留未知值并触发 fail-closed。

## Task 5：实现价格条件市价单生命周期

**文件：**

- 修改 `backend/app/services/gate_trading_client.py`
- 新增 `backend/tests/test_gate_price_orders.py`

**要求：**

- 补仓与止盈都提交 `strategy_type=0`、`price_type=0`、初始单市价 IOC。
- long 补仓使用 rule=1；short 补仓 rule=2；long 止盈 rule=2；short 止盈 rule=1。
- 止盈必须 `reduce_only=true`；补仓必须 false。
- 冻结 dual mode 的 initial size 符号：正数增加 long/减少 short，负数增加 short/减少 long；部分平仓使用有符号 size + reduce_only，禁止 mixed/reversal；全平仓 `size=0` 时必须使用与方向一致的 `auto_size=close_long|close_short` 和官方要求的 order type。
- 创建、按 ID 查询、列 open/finished、取消单笔；取消超时不得创建替代单。
- Gate 未承诺条件单 `initial.text` 支持 `t-` 唯一自定义 tag，因此不能将它作为幂等恢复依据。创建超时且无数值父 ID 时，即使 open/finished 搜索不到也必须保持 unknown、暂停并人工核对；只有授权 TestNet 能证明并记录该字段原样 round-trip 后，后续独立计划才可启用 tag 恢复。
- 创建前用新鲜 latest trade（年龄不超过配置阈值）验证 rule=1 的 trigger 严格大于 last、rule=2 严格小于 last；等价、反向或行情过期都拒绝。
- 只有 Gate 明确 cancelled 才允许协调层创建新条件单；triggered/finished/unknown 都禁止替代。
- 条件单触发后必须保存返回的 `trade_id`（其为新普通订单 ID），将 `ManagedOrder` 绑定到子订单并继续查询普通订单/fills；未建立该关联不得结算或恢复。
- repository 状态转换测试必须证明把 child ordinary ID 写入统一 `gate_order_id` 不覆盖 `gate_price_order_id`，重复相同绑定幂等、不同 child 冲突，且 ordinary ID 全表/namespace 唯一。
- expiration 使用有界配置，不允许 0/负数或超协议范围。

## Task 6：实现成交与恢复快照 DTO

**文件：**

- 修改 `backend/app/services/gate_trading_client.py`
- 新增 `backend/tests/test_gate_recovery_snapshot.py`

**要求：**

- 查询 fills，解析 canonical positive int64 trade ID、order ID、有符号 `size`、`close_size`、contract、text/tag、price、fee 与 Gate 发生时间。
- 在取绝对数量前，必须结合 ManagedOrder 的 side、purpose、reduce_only、contract、order/tag 验证 `size/close_size`：只接受纯开仓或纯减仓，拒绝先平后反向开仓、mixed/reversal、方向错误和跨合约成交。
- Gate 时间统一为 aware UTC，并传给 `ExecutionRepository.record_fill(..., occurred_at=...)`。
- 恢复快照一次返回 account、positions、ordinary orders、price orders、fills 水位和 server/local clock skew。
- 同一 client tag 多个活动订单、未知订单、方向/数量不一致都返回明确 discrepancy，不自动认领。
- 使用 Task 1 的 watermark 表与 repository batch-ingest API：每轮先读取 Gate server time 并冻结闭合 `to`，`from` 取持久水位减重叠窗口；整个分页固定同一 `from/to`，不得使用移动上界。优先逐 unresolved order 查询成交。分页必须有最大页数/项目数，任何截断或可能跨过最长停机窗口都 fail closed；完整批次落库后才把水位推进到冻结 `to`。测试分页期间并发新增成交不会被旧窗口漏记或被新水位跳过。

## Task 7：实现适配器协调服务（无循环）

**文件：**

- 新增 `backend/app/services/order_reconciler.py`
- 新增 `backend/tests/test_order_reconciler.py`

**要求：**

- 对 create/cancel/query 使用 `ExecutionRepository` intent 流程，不直接写 ORM。
- 模式/杠杆通过账户动作 journal；订单 create/cancel/query 通过扩展后的 order+intent repository 接口。计划文件范围必须包含相应 models/migration/repository 测试，不能只新增 reconciler。
- create：prepare ManagedOrder+intent → 独立事务 mark dispatching → Gate call → mark submitted/confirmed。恢复时 prepared 表示从未获准发送；dispatching 表示可能已发送。普通订单可按官方 tag 有界查询，找不到仍 unknown并暂停；price-order dispatching/超时没有可靠 tag 恢复，直接 unknown并人工核对，不得重建。
- account journal reconcile：只读查询 mode/cross/leverage；全字段匹配目标才 confirmed，否则 unknown，不重发。
- cancel：持久化 intent → Gate cancel → 查询确认最终状态；unknown 时返回 pause-required。
- ingest fills：逐条调用 repository，重复事件无副作用，冲突暂停。
- 不在本任务计算策略价格，不维护每秒循环，不自动重试未知写结果。

## Task 8：安全的 TestNet 合约测试入口

**文件：**

- 新增 `backend/app/cli/testnet_smoke.py`
- 新增 `backend/tests/test_testnet_smoke_cli.py`
- 修改 `.env.example`、`README.md`

**要求：**

- 默认 dry-run，只执行只读预检并打印脱敏摘要。
- 真实 TestNet 写入必须同时满足：`--execute`、environment=testnet、connection purpose=trading、明确 symbol、`--max-contracts`、交互外显确认被显式 `--yes` 替代。
- 仅允许最小张数；冻结顺序为：模式/杠杆核对 → 单笔最小市场开仓并查询成交 → 在该仓位上做 reduce-only 条件单 create/query/cancel（或意外触发处理）→ 最终 reduce-only 市价清理剩余仓位 → 确认仓位归零。任一步 unknown 立即停止自动写入并输出人工恢复指引。
- 风险上限同时包含 `--max-contracts`、`--max-notional-usdt`、最大行情年龄和最大允许滑点；市价开/平仓必须把该限制映射到 Gate `market_order_slip_ratio`（同时做本地上限校验），任一无法计算/超限则停止。
- 真实验收在已建立的最小仓位上创建一张只会减仓的 `reduce_only` 条件单：基于新鲜 last 选择满足 Gate 严格 rule 方向的价格，create→保存父ID→query→cancel→确认 cancelled。不能宣称“保证不触发”；若意外触发，立即查询 child ordinary order/fills、复核仓位，并只用 reduce-only 清理剩余仓位，状态 unknown 时停止人工处理。触发与父子关联未实际发生时 README 明确标为未验收。
- CLI 必须接收 `--strategy-id`，在 account/contract 租约内通过 repository 创建专用 smoke `StrategyRun` 和实际测试侧 `SideCycle`；所有 smoke ManagedOrder/intent/fill 依赖该 run/cycle并留存审计。正常结束置 stopped，异常/unknown置 error，不删除历史；禁止 CLI 绕过 repository 直调写适配器。
- CLI 永不接受命令行 Key/Secret，仅读取已加密数据库连接；输出无资产明细和凭据。
- 单元/集成测试全部使用 mock transport。本地门禁全部通过后，主代理才可使用用户已授权的 TestNet 凭据做一次最小真实验收；没有 TestNet 余额时只报告预检结果，不尝试 live。

## Task 9：阶段验证与文档

- 后端全量、前端回归、生产构建、迁移、敏感扫描全部通过。
- 使用官方 OpenAPI 模型 fixture 验证普通单、条件单、fill 和模式设置字段。
- README 明确本阶段只有显式 CLI 可写 TestNet，worker/网页启动尚未启用。
- README 必须明确后续尚未完成：WebSocket、每秒撤旧挂新循环、双腿并发与单腿失败补偿平仓、启动/断线恢复编排、预算/MMR运行监控、唯一worker、运行控制网页与PushPlus。本REST阶段不得宣称完成执行引擎。
- 不将任何真实 Key、Secret、Token、IP 或服务器密码写入代码、测试、日志或文档。

## 验收门槛

1. 所有写请求在 mock transport 下覆盖成功、超时、5xx、429、无效 JSON、未知状态和重放。
2. create 请求绝不自动重试；普通订单超时可按官方支持的 tag/已知 ID 有界恢复。条件单 create 超时且没有父 ID 时只能标记 unknown、暂停并人工核对，不能通过未承诺的 `initial.text` 推断或重建。
3. live 在本阶段无条件硬拒绝且不存在配置后门；只读连接不能构造交易客户端。
4. 条件止盈始终 reduce-only，方向规则与多空镜像测试通过。
5. 适配器不直接写 ORM，所有执行状态变更经过 `ExecutionRepository`。
6. 未完成本地门禁前不得调用真实 TestNet；真实验收只允许用户已授权的最小仓位。
7. account identity 命名空间与 account/contract 租约能阻止同一 Gate 账户的多把 API Key 并发管理同一合约。
8. fills 的 size/close_size 证明、持久水位和分页截断 fail-closed 测试通过。
9. 所有 Gate 写动作在 I/O 前都有 durable dispatching 记录，每个持久化/I/O 崩溃窗口的恢复测试通过。
