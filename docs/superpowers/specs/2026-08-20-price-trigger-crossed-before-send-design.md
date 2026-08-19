# 条件触发价发送前越线恢复设计

## 背景

2026-08-19 13:49:15 UTC，空仓移动止盈在撤销旧条件单后准备创建触发价 123.30 的新单。Gate 最新成交价已变为 123.32，严格预检在 POST 前正确拒绝了已经越线的触发价，但协调层把所有 `GatePreSendValidationError` 都映射为停写，导致策略进入 `error`。

本设计只处理“最新成交价已经越过触发价”这一种有明确交易语义、且能证明尚未向 Gate 发送条件单的竞态。行情陈旧、未来时间、时钟校准失败、身份或租约冲突、Gate 返回结果未知等错误继续 fail closed。

## 目标语义

1. 条件单创建前必须继续读取 Gate 最新成交并验证触发价位于正确一侧。
2. 若触发价已被越过，证明原条件已经发生：
   - 止盈单改为发送相同方向、数量和层级的普通 reduce-only IOC 市价单；
   - 补仓单改为发送相同方向、数量和层级的普通 IOC 市价单。
3. 价格条件单本身不得 POST 到 Gate，不得伪造 Gate 父单 ID。
4. 本地将未发送的价格条件单记录为“本地取消”，创建意图记录为失败，并使用固定错误码 `price_trigger_crossed_before_send`。该终态必须允许同一业务槽继续生成下一次条件单。
5. 立即市价回退必须有独立、确定性的 client tag 与幂等键，崩溃重放不得重复下单。
6. 市价成交继续走既有普通单确认、成交恢复、补仓建批次和聚合止盈分摊逻辑，不建立第二套账本。

## 方案选择

### 采用：本地终结条件单，再通过执行动作层发送幂等普通单

协议层抛出专门的 `GatePriceTriggerCrossed`，持久层使用尚未消费的预检 permit 原子证明状态仍为 prepared、租约与订单身份未变、Gate ID 为空，然后把订单终结为 canceled、终态成交上限设为 0，把意图终结为 failed 并写入固定错误码。协调层将这个可证明终态投影为已完成的“条件单被越线替代”结果。执行动作层收到该结果后，以原动作的数量、方向、purpose 和 layer 创建普通市价单。

优点是外部副作用仍全部经过 durable intent，崩溃窗口可恢复，且复用现有普通单与账本路径。代价是需要为一种本地取消终态补充严格的生命周期验证。

### 不采用：忽略错误并等待下一轮

如果市场仍处于触发线之外，下一轮会再次得到相同预检错误；即使价格后来回到可挂单区域，也已经违背回调到线即执行的语义。

### 不采用：直接把已越线条件单 POST 给 Gate

Gate 对立即满足条件单的接受和回显不能作为稳定协议，且会放弃发送前边界校验，无法证明是否已经触发或重复创建。

## 持久化状态

越线且未发送的价格单使用已有字段表示：

- `ManagedOrder.status = canceled`
- `ManagedOrder.terminal_fill_quantity = 0`
- `ManagedOrder.gate_price_order_id = NULL`
- `ManagedOrder.gate_order_id = NULL`
- `ExecutionIntent.status = failed`
- `ExecutionIntent.error_code = price_trigger_crossed_before_send`
- `ExecutionIntent.gate_order_id = NULL`

只有上述完整组合才是可重放的“本地越线取消”。普通 failed 价格单、带 Gate ID 的 canceled 单、未知单均不允许走该分支。

下一次价格单准备允许两类 predecessor：原有“Gate 父单已确认撤销”，以及上述“POST 前本地越线取消”。SQLite 的活动价格流唯一索引本来不包含 canceled，因此无需数据库迁移。

## 数据流

1. 引擎产生 `CreatePriceOrderAction`。
2. 仓储准备价格单与意图，并发放仅用于 GET/预检的 permit。
3. 客户端读取 Gate 最新成交。
4. 若价格仍在触发线正确一侧，沿用现有 consume、最终 claim、POST 和精确父单确认流程。
5. 若价格已越线：
   - 使用 permit 原子终结本地价格单；
   - 协调层返回 `completed / price_trigger_crossed_before_send`；
   - 动作层创建确定性 ordinary fallback；
   - 确认订单并恢复 fills；
   - 下一轮既有 `_process_completed_orders` 建立补仓批次或分摊止盈退出。

## 幂等与故障边界

- 越线终结只接受尚未 consume 的 permit；一旦 durable intent 已进入 dispatching，就不能声明“从未 POST”。
- ordinary fallback 的幂等键绑定原价格单 ID，重复执行只会恢复同一普通单。
- 若普通单 POST 结果未知，继续使用现有 ordinary unknown 恢复并停写，绝不重发。
- 若 Gate 最新成交陈旧或在未来，仍返回 `price_preflight_blocked` 并停写。
- 若本地终结事务发生身份、版本或租约冲突，按本地校验失败停写。

## 现有事故恢复

部署时先停止 worker，备份数据库并核对 Gate SOXL 仓位及活动委托。本次遗留 order 1493 / intent 2963 只有在以下条件全部成立时才转换为本地越线取消：两者仍为 prepared、无任何 Gate ID、payload 仍为 short take_profit 30 张、trigger 123.30，Gate 当前不存在对应活动单，Gate 与本地仓位一致。转换后记录审计事件，再通过既有策略 restart 请求恢复 run 12；不补偿历史订单、不触碰 BTC。

## 测试与验收

- 协议测试区分“越线”与“行情陈旧”。
- 仓储测试证明 permit 只能终结一次、没有 Gate ID、终态允许精确下一 attempt，并拒绝租约/版本/身份冲突。
- 协调层测试证明越线终态可在崩溃重放后仍投影为 completed；普通 failed 仍 manual recovery。
- 动作层测试覆盖止盈 reduce-only 与补仓非 reduce-only 的 ordinary fallback、确定性幂等键和 fill recovery。
- 完整后端测试、compileall 与 diff-check 通过后部署。
- 上线后验证 Gate/本地仓位一致、unknown intent 为 0、worker observing/error null、数据库 quick_check 正常，并连续观察真实订单状态和异常通知。

## 明确不做

- 不降低 Gate 结果未知、时钟错误或陈旧行情的停写级别。
- 不改变四档止盈、聚合比例、补仓层级、首单大小或杠杆。
- 不修改 BTC 或用户人工仓位。
- 不以直接 SQL 伪造任何 Gate 订单、成交或利润。
