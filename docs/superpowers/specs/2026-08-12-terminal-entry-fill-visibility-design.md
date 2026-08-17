# 终态首单成交明细延迟恢复设计

## 故障

循环策略的单批止盈成交后，执行器正确创建了一笔新的普通市价首单。Gate 订单接口立即返回 `filled` 和完整终态数量，但紧随其后的账户级成交恢复尚未看到刚产生的成交明细，仍以零条成交返回成功。本地因此出现“订单终态已成交，但 `filled_quantity=0` 且没有虚拟批次”的短暂状态；下一轮直接执行 entry completion 时因 batch 不存在而停机。

## 设计

- `filled` 的 initial/replenishment 订单进入 entry completion 前，必须先证明本地 `filled_quantity == requested_quantity`。
- 数量不足时，使用订单已持久化的明确 Gate child/order ID，复用现有 `_ingest_exact_fills`：最多20轮、每轮0.25秒，只查询该订单成交明细，直到精确数量齐全。
- 精确成交经现有绑定验证后，用 `record_fill` 原子写入 ExecutionFill、订单累计量和 VirtualBatch，再运行 entry completion。
- 禁止重建订单、禁止列表猜测订单身份。缺少 Gate ID、成交超量或5秒内仍不足均保持 fail-closed。
- 已完整入账的订单不增加任何 Gate 查询；重放继续幂等。

## 当前实盘恢复

先用 Gate order `350999296981452055` 的唯一成交 `6359730` 恢复多仓7张@139.08，核对本地/交易所多7、空32后再恢复策略。恢复阶段不创建新首单；现有 order166 本身就是这一轮首单。

## 验证

- 回归测试构造 terminal-filled initial order 但零本地 fills/batch，断言 worker 先执行精确成交恢复，再完成 entry completion。
- 断言精确恢复参数包含 run connection、contract、明确 Gate order ID 和 requested quantity。
- 已有完整 batch 的成交处理测试保持不调用精确恢复。
- 运行 worker/runtime 专项及全后端测试，上线后核对持仓、批次、活动订单、worker与通知。
