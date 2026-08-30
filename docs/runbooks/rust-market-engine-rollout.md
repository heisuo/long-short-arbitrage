# Rust 行情策略引擎上线与回滚手册

本手册适用于 `/opt/gate-quant-console` 的单机 Docker Compose 实盘部署。Rust 容器只接收 Gate 公共 BBO，以事件驱动方式维护逐 tick 触线、峰值、回调和策略组唯一聚合目标并产生候选；它不挂载数据库，不接收 Gate API Key，也不能绕过 Python 的版本、仓位、reduce-only、幂等意图和成交落账校验。

## 三种模式

- `MARKET_ENGINE_MODE=python`：Python 保留公共行情和策略决策权；Rust 容器可以运行，但 Worker 不连接它。
- `MARKET_ENGINE_MODE=shadow`：Python 仍是唯一真实下单决策源；Rust 同时计算，逐候选严格比对并按 engine generation 记录推广证据。
- `MARKET_ENGINE_MODE=rust`：Rust 产生策略候选，Python 只在安全校验、意图持久化和 Rust `CandidatePrepared` 确认后向 Gate 提交订单。Rust 断开、健康过期、版本缺口或未知下单结果都会关闭执行栅栏；不会静默回退到 Python 决策。

所有模式都使用 `/run/gate-quant/market-engine.sock`。`market-engine` 对 socket 卷具有读写权，`worker` 只读挂载；`api`、`web` 不挂载该卷。

## 上线前门槛

在开发机和服务器都记录当前 Git SHA，并确保以下命令全部退出 0：

```bash
docker compose --env-file .env.example config --quiet
docker compose build market-engine api worker web
docker run --rm \
  -v "$PWD:/repo" \
  -v "$PWD/market-engine:/work" \
  -v "$PWD/backend:/backend" \
  -w /repo/market-engine rust:1.89 \
  sh -c 'rustup component add rustfmt clippy >/dev/null && cargo fmt --check && cargo clippy --all-targets --all-features -- -D warnings && cargo test --release'
backend/.venv/bin/python -m pytest backend/tests -q
cd frontend && npm test -- --run && npm run build
```

部署前还必须完成：

1. 停止任何新的配置变更，记录 Worker 容器 ID、镜像 ID、RestartCount、运行 phase 和当前 `.env` 的 SHA-256。
2. 只读核对 Gate 双边仓位、活动普通单、本地活动批次、未完成意图和 SQLite 账本。每张活动普通单必须是本地已绑定的 `base_refill` GTC，且合约、方向、剩余张数、冻结参考价和 `tif=gtc` 完全一致；不得存在旧条件单或其他未管理订单。任一不一致立即中止。
3. 使用 SQLite online backup 备份命名卷数据库，执行 `PRAGMA integrity_check` 和独立恢复演练；备份 `/opt/gate-quant-console` 的已跟踪应用文件与 `.env`，不要输出凭据内容。
4. 保存 `docker compose config --images`、四个旧镜像 ID和当前可回滚 Git SHA。禁止使用 `docker compose down -v`。

## 部署影子模式

先把 `.env` 中的模式明确设为 shadow；不要同时改交易授权、策略参数或币种：

```bash
cd /opt/gate-quant-console
sed -i 's/^MARKET_ENGINE_MODE=.*/MARKET_ENGINE_MODE=shadow/' .env
docker compose config --quiet
docker compose build market-engine api worker web
docker compose up -d --no-deps market-engine
docker compose up -d --no-deps api
docker compose up -d --no-deps --force-recreate worker
docker compose up -d --no-deps web
docker compose ps
```

启动后确认：

- Python 仍是唯一订单来源，仓位审计显示 `Rust Shadow`；
- Rust health 为新鲜 `healthy`，generation、订阅、BBO、事件队列/求值延迟、峰值/回调和聚合 tracker 都有真实值；
- 仓位审计只显示一个策略组聚合目标，并正确显示当前价格层级、冻结完整首仓、真实剩余张数、回补缺口、GTC 价格和订单状态；同向/同币种跨仓不得显示两腿组合盈亏；
- 若存在部分首仓，Gate 上必须恰有一张对应的普通 GTC 回补单；再次减仓前必须先撤单并核对撤单竞态成交，完全耗尽的首仓不得留下回补单；
- `market-engine` 环境中没有 `APP_MASTER_KEY`、Gate 凭据或 `DATABASE_URL`，挂载中没有 `gate_quant_data`；
- 所有容器 RestartCount 为 0，Gate/SQLite 对账一致，未出现部署诱发订单或 PushPlus 服务故障。

## 30 分钟影子观察

从 Rust 首次 `ready` 后计时至少 30 分钟，每分钟采集一次但不修改状态：

```bash
docker stats --no-stream
docker compose ps
docker compose logs --since 70s market-engine worker
```

同时从仓位审计/健康 checkpoint 记录：CPU、内存、WS generation/reconnect、batch p50/p99/max、buffer depth/high-water、faults、resnapshot、version gap、shadow matched/mismatched、持久化错误和 Gate/SQLite 对账结果。

只有下列条件全部满足才能考虑晋级：连续 30 分钟零 mismatch、零 overflow、零 generation/version 错误、零服务故障通知、容器零重启、行情与健康持续新鲜、真实仓位对账一致。否则继续保持 shadow 或按下文回滚。

## 晋级 SOXL

晋级必须在可证明的安全边界进行。先暂停 Worker/关闭执行栅栏，重新做 Gate/SQLite/活动订单/未知意图核对，再把 `.env` 明确改为 `MARKET_ENGINE_MODE=rust` 并只保留已授权且通过观察的 SOXL；其他币种必须停止或留在另一个未晋级策略组，不能在同一 Worker 内自动混用决策模式。

```bash
cd /opt/gate-quant-console
docker compose stop -t 30 worker
# 在这里执行既有只读 Gate/SQLite 严格对账；失败时不得继续。
sed -i 's/^MARKET_ENGINE_MODE=.*/MARKET_ENGINE_MODE=rust/' .env
docker compose config --quiet
docker compose up -d --no-deps market-engine
docker compose up -d --no-deps --force-recreate worker
```

仅在新 generation 完成完整 snapshot 且出现 `EngineReady` 后才允许执行栅栏打开。验收一次动态配置刷新、一次受控 Worker 重启，以及一次自然订单生命周期；若观察期没有自然触发，则只验证不写 Gate 的诊断候选，禁止为了验收人为制造真实订单。

## 回滚

发生 mismatch、队列溢出、健康过期、代际错误、未知 Gate 结果、账实不一致、异常重启或服务故障时立即停止晋级：

```bash
cd /opt/gate-quant-console
docker compose stop -t 30 worker
sed -i 's/^MARKET_ENGINE_MODE=.*/MARKET_ENGINE_MODE=python/' .env
# 恢复已记录的上一版应用、compose、.env 和镜像标签/ID。
docker compose config --quiet
# 执行 Gate/SQLite 恢复与严格对账；不得重发 unknown 候选。
docker compose up -d --no-deps api
docker compose up -d --no-deps --force-recreate worker
docker compose up -d --no-deps web
```

数据库只有在迁移或写账事实确实需要恢复、且 Worker 与所有 writer 已停止时，才从已经验证的 online backup 恢复。不得手工伪造仓位/成交/意图状态，不得删除命名卷。

## 本次部署证据

以下字段由执行部署的人在验收时填写，不得包含密码、Token 或 API Secret：

| 项目 | 记录 |
|---|---|
| 部署 Git SHA | `633dede`（Rust 二进制 `85c0469`；2026-08-29 UTC，Python 模式待命部署） |
| 回滚 Git SHA | `64f3647`；旧引擎镜像另存为 `gate-quant-market-engine:rollback-pre-85c0469` |
| market-engine/api/worker/web 镜像 ID | engine `sha256:86880d32f433...`；api/worker `sha256:c978d050f9cb...`；web `sha256:b670c3...` |
| 数据库/应用/.env 备份与 SHA-256 | `/opt/gate-quant-backups/rust-tls-20260829T192500Z-85c0469`；DB `06afa1c46e59...`，应用 `1ef987bf8467...`，env `3ecfcb1625e8...`；DB quick-check `ok`、revision `20260829_23` |
| shadow 开始/结束 UTC | 未开始；SOXL 周末订阅成功但无新 BBO，按 fresh-quote 门槛保持 Python 模式 |
| shadow mismatch/overflow/fault/restart | 待开盘观察；待命引擎、Worker、API 当前均零重启，部署后无新增服务故障通知 |
| CPU、内存、batch p50/p99/high-water | 将 socket 健康检查由 1 秒降至 10 秒后，待命引擎 5 次采样为 4 次 0.00%、1 次健康检查 2.32%，约 776 KiB；shadow batch 指标待开盘 |
| SOXL 晋级 UTC 与 engine generation | 未晋级；必须在新 BBO 到达后完成 30 分钟 shadow 门槛 |
| 受控生命周期或只读诊断证据 | 生产 SOXL 快照：WS generation 1、订阅确认、零 fault、因休市零 quote；真实 DB idle group：`EngineReady`、plan/gate epoch 1、连续健康帧 |
| 最终 Gate/SQLite 对账 | 部署后直接只读 Gate 核对：long 251 = local 251、short 13 = local 13、普通单 0、条件单 0、dual 模式；run 12 与 Worker 均保持 running/observing，Python Worker 容器未重启 |
