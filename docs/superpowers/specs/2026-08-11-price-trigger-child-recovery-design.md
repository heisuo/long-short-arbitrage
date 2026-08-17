# Gate 条件单子订单恢复设计

## 背景与已证实故障

SOXL 空侧补仓条件父单在 Gate 触发后生成子订单并完整成交 7 张，但本地父单仍保持 `open`、没有绑定子订单 ID、没有导入成交和创建补仓批次。Gate 空仓为 14，本地账本空仓为 7，仓位保护按设计触发 `POSITION_LEDGER_MISMATCH` 并停止 worker。

故障由两处独立缺陷串联造成：

1. `OrderReconciler.reconcile_order()` 将已有父单 ID 且本地状态为 `open` 的条件单视为已完成，不再查询 Gate，因此无法观察随后发生的外部触发。
2. Gate 自动生成的子订单 `text` 为 `ao-<parent_id>`；普通订单解析器只接受本系统主动下单的 `t-...` 标签，无法解析真实条件单子订单。

## 方案比较

### 方案 A：放宽所有普通订单标签

允许任意 ASCII `text`。实现最少，但会削弱普通订单来源证明，使未知外部订单更容易被误认，拒绝。

### 方案 B：仅依赖账户成交历史恢复

跳过父单和子订单终态，直接从成交历史补账。能恢复当前事故，但正常实时链路仍坏，且失去父单到子单的确定绑定，拒绝。

### 方案 C：持续父单对账 + 专用自动子单身份验证

已知条件父单处于 `open` 时，`reconcile_order()` 仍按永久父单 ID 查询 Gate；观察到 `triggered` 后绑定 Gate 返回的子订单 ID。新增专用子订单读取路径，只接受精确的 `ao-<已绑定父单ID>`，同时校验子订单 ID、合约、方向、数量和 reduce-only。普通订单 `t-...` 规则保持不变。采用此方案。

## 数据流

1. worker 从本地读取活动条件父单和 create intent。
2. reconciler 即使本地父单为 `open`，仍使用持久化父单 ID GET Gate。
3. Gate 返回 `triggered + trade_id` 后，仓储原子绑定子订单 ID，父单本地状态转为 `submitted`。
4. worker 使用专用接口 GET 子订单，要求 `text == ao-<parent_id>`，并校验已知身份字段。
5. 子订单终态为 `filled` 时，先记录终态数量，再按子订单 ID读取并验证精确 fills。
6. fills 幂等写入后，现有 `apply_entry_order_completion` 创建第 1 层空侧批次。
7. 仓位保护确认 Gate 与本地均为多 7 / 空 14 后，策略继续运行。

## 安全边界

- 不关闭或降低 `POSITION_LEDGER_MISMATCH` 保护。
- 不接受任意 `ao-...`；必须精确匹配当前已持久化父单 ID。
- 不根据数量猜测成交归属；父单 ID、子订单 ID、合约、方向、数量、reduce-only 和 fill order ID 必须全部一致。
- 不重复 POST 条件单，不伪造成交，不直接修改 Gate 仓位。
- fill 和批次写入沿用现有幂等键；重复启动不得重复入账。
- 部署前做 SQLite online backup；worker 保持停止，直到新代码和读取验证完成。

## 测试与验收

- 回归测试证明本地 `open` 条件父单会再次查询，并能推进为 `triggered`。
- 回归测试使用真实脱敏形状 `text=ao-<parent_id>`，专用接口成功，普通接口仍拒绝。
- 错误父单标签、错误方向/数量/reduce-only 均拒绝。
- 实时 worker 测试覆盖父单触发、子单 full fill、fill ingestion、补仓批次创建及最终仓位一致。
- 全量后端测试、compileall、Compose config 和 diff check 通过。
- 生产恢复后本地新增且仅新增一笔 7 张、134.78 的空侧第 1 层批次；Gate 与本地多空数量一致，worker 无重启和错误日志。

