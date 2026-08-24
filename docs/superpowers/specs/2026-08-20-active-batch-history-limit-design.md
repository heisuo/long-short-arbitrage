# 活跃批次上限与历史批次解耦设计

## 背景

`MAX_ACTIVE_BATCHES = 31` 表示单侧最多同时保留一个首仓和三十层补仓。`VirtualBatch` 表同时保留活跃批次与已经完全核销的历史批次，用于成交统计、聚合止盈成本回查和仓位审计。

当前仓储实现错误地在创建新批次和重新排序时对同一侧周期的全部 `VirtualBatch` 行计数。生产 long cycle 13 已有 31 条历史记录，其中 22 条 `remaining_quantity = 0`，实际只有 9 条活跃记录。Gate 的 layer 9 补仓 order 1585 全成 24 张后，仓储因此抛出 `FillConflict: side cycle reached its virtual batch safety limit`，导致成交写账事务回滚。

## 目标与不变量

- 31 的上限只约束 `remaining_quantity > 0` 的活跃批次。
- 已耗尽历史批次继续保留，不删除、不改成本、不破坏统计与审计引用。
- 第 32 个真实活跃批次继续 fail closed。
- 新批次仍按 `opened_at`、`source_order_id` 和 ID 确定性排序；历史行数超过 31 时允许重新排序。
- 不放宽单订单成交数量、成交身份、Gate 子单绑定、租约或未知结果校验。
- 生产恢复只读取 Gate 已存在的原始 child/fill，不重发订单、不伪造 fill、不修改 BTC。

## 实现设计

### 新批次容量校验

在 `_record_fill_in_session` 创建新 `VirtualBatch` 前：

- 单笔 `record_fill` 路径使用 SQL 统计同侧 `remaining_quantity > 0` 的批次数；最大历史 `sequence_no` 仍从全部历史记录取得。
- 批量 `ingest_fill_batch` 路径从预载批次中只统计 `remaining_quantity > 0` 的项目。
- 如果活跃数已经达到 31，则继续抛出原有 `FillConflict`；否则允许创建新批次。

### 重新排序校验

`_resequence_batches` 与 `_resequence_preloaded_batches` 继续对全部历史记录重新分配唯一、连续的 `sequence_no`，从而保持迟到成交恢复时的时间顺序。两者的安全判断改为只计算活跃项目；历史记录超过 31 本身不再构成冲突。

不新增迁移：现有 `sequence_no` 为整数且数据库唯一约束支持超过 31 的历史序号。

## 测试设计

新增真实 SQLite 仓储测试覆盖：

1. 同侧已有 31 条历史批次、仅少量活跃时，新的开仓成交可以写入，并形成第 32 条历史批次。
2. 上述路径能完成确定性重新排序，历史批次和耗尽状态保持不变。
3. 同侧已有 31 个活跃批次时，第 32 个新批次仍抛出 `FillConflict`，成交与订单写账整体回滚。
4. 批量成交恢复路径与单笔路径遵守同一活跃计数语义。

完成专项测试、受影响测试和后端全量回归，再做编译与差异检查。

## 生产恢复

1. 保持 Worker 停止，重新核对 Gate/local 差额仍为 long 24、short 0，Gate 无活动普通单/条件单，unknown intent 为 0。
2. 备份数据库、应用和环境，验证数据库 `quick_check` 与备份哈希。
3. 部署验证后的仓储代码，共享新镜像给 API/Worker。
4. 通过现有 `strategy.restart.request` 和 Worker 启动恢复 run 12。
5. 既有精确 fill recovery 重新读取 child `350999297075358746` 的 trade `7197597`，写入 order 1585 的 24 张成交并创建 layer 9 批次；随后 `apply_entry_order_completion` 推进补仓状态。
6. 观察 Gate/local 都为 long 209、short 25，unknown intent 为 0，Worker `observing` 且无新异常；核对活动条件单、本地托管单、通知、数据库与公网健康。

## 非目标

- 不清理或归档历史批次。
- 不提高单侧 31 个活跃批次的策略上限。
- 不改变聚合比例、移动止盈、补仓触发条件或首单大小。
- 不处理此前独立的 SQLite 通知写锁问题。
