# Gate 条件单撤单回包兼容设计

## 问题

部署 `a52fcaf` 后，实盘连续出现 `cancel_price_triggered:gate_cancel_unknown`。这些 Gate 条件单均已实际撤销，明确父单 GET 也能确认 `finished/cancelled`，但本地在 DELETE 返回后立刻进入 `unknown`。抓取真实 DELETE 回包后确认：Gate 在该接口把 `create_time` 返回为 16 位微秒时间戳，例如 `1787046303075290`；而 GET 返回秒级时间戳。Gate Futures API 的字段说明和示例也采用秒级值，并将该字段标记为非必填。通用解析器按秒级时间严格解析 DELETE 回显，因此拒绝了这份实际成功的撤单结果。

## 约束

- 不重复 DELETE，不通过列表猜测订单。
- 不降低未知创建父单恢复的时间窗口校验。
- GET 和列表返回仍严格要求合法的秒级 `create_time`。
- 只放宽 DELETE 的即时回包；其余身份、数量、触发价、方向、reduce-only 和 order type 校验保持不变。

## 设计

`GatePriceTriggeredOrder.created_at` 改为可选值。`_parse_price_order` 增加 `parse_created_at` 参数，默认 `True`；GET、列表和创建确认沿用默认严格解析。`_cancel_price_order` 解析 DELETE 回包时显式传入 `False`，不把该端点格式不一致且不参与撤单身份判定的 `create_time` 转成时间。未知父单恢复在比较时间窗口前显式拒绝 `None`。

撤单协调器仍必须在 DELETE 后按明确父单 ID 执行 GET，并以 GET 的完整响应作为最终 `canceled/triggered` 证明。因此放宽 DELETE 回包不会让缺失时间字段直接授权本地终态。

## 验证

- 新增回归：DELETE 回包无 `create_time`，以及返回真实微秒级 `create_time`；随后 GET 有完整字段且为 canceled，两种情况都必须只 DELETE 一次并落库 confirmed/canceled。
- 新增回归：未知父单恢复的 GET 无 `create_time` 仍必须拒绝。
- 运行价格单专项及完整后端测试。
