# Gate 多空双开量化控制台

本项目是一套面向 Gate USDT 永续合约的多空双开量化系统，包含网页配置、双向独立循环执行、回调补仓、聚合移动止盈、仓位审计、套利统计和 PushPlus 通知。执行 Worker 支持正式环境，但必须同时满足交易连接、合约白名单、仓位上限、保证金上限和实盘确认口令等安全条件；默认配置不启用自动交易。

## 已实现

- 本地管理员初始化、Argon2 密码校验、HttpOnly 会话与 CSRF 防护
- Gate 正式环境 / TestNet API 连接；API Key 与 Secret 使用 Fernet 加密落库
- 保存前读取 `/account/main_keys`，按连接用途校验主账户 APIv4 Key 的 futures 只读或读写权限
- 账户余额、永续持仓和合约列表只读查询，合约缓存与手动刷新
- 单次 / 循环、多空双开、开仓加倍、杠杆、首单保证金、最大层数等配置
- 30 层回调补仓表和实时最大仓位预算
- 策略组唯一聚合目标：按当前最优可成交平仓价计算多币种、多方向所处的理论网格深度，只聚合最深的一侧；同向、同币种跨仓和跨币种只是同一目标的三种执行方式
- 同向与同币种跨仓按目标滚动首仓冻结完整张数的 `1 ÷ (2 × 当前价格层级 N)` 计算聚合张数，四舍五入且最低 1 张，继续使用各自虚拟价移动止盈；只有跨币种模式计算两腿 USDT 组合盈亏
- 滚动首仓部分被聚合后立即在冻结参考价挂普通 GTC 限价开仓单补足；首仓完全耗尽时不再挂回补单，自动晋升下一批次并继续分配
- 策略新建、回读编辑、后端校验/预览接口和脱敏审计日志
- Alembic 无损迁移、执行运行/双边轮次/订单/逐笔成交/虚拟批次/幂等意图/worker 租约持久化
- 保证金转张数、回调补仓、滚动基准仓、四档组合移动止盈和预算/MMR 风控纯算法
- 幂等执行仓储：按成交事实重放、组合减仓分配、跨重启状态恢复基础和单 worker 租约
- 响应式网页、Docker Compose 单机部署
- 默认只读的 TestNet smoke CLI；执行模式具有最小张数、最大名义价值、行情年龄和市价滑点四重上限，并持久化专用 run/cycle/order/intent/fill 审计记录
- PushPlus APP 通道设置、加密 Token、持久通知出站箱、静默期去重、后台发送与失败重试
- 单实例执行 Worker：启动先恢复订单、成交、条件单和本地批次账本，再按唯一租约持续执行；网页显示脱敏心跳和故障状态
- 网页启动、运行中首单保证金更新、跨方向首仓聚合热切换、一键平仓、逐层仓位审计与多空合并套利统计
- 同一 Gate 账户可建立多币种策略组：补仓/止盈参数共用，杠杆与首单保证金逐币种配置，币种可独立启动、仅退出、平仓和后续添加
- 分组模式由一个账户级 WebSocket 汇集成交价、最优买卖价和私有成交；补仓与平仓在本地触发后仅提交 reduce-only/普通市价 IOC，不新建 Gate 条件平仓单
- 跨币种首仓聚合：共用全组唯一目标，按目标当前价格层级计算份额；源执行器按源尾仓固定入场名义价值换算目标张数，并依次提交源尾仓与目标滚动首仓减仓
- 可选 Rust 公共行情策略引擎：逐条 BBO 立即执行触线、峰值和回调轻量计算，支持 Python、影子严格比对、Rust active 三种显式模式；真实 Gate 下单仍由 Python 的版本/仓位/幂等/成交账本安全边界控制

默认补仓总量为 `105B`，不开仓加倍时单边为 `105B + 1B = 106B`；开启后多空两侧首单均由 `1B` 增至 `2B`，后续补仓倍数不变，因此单边最大为 `105B + 2B = 107B`。默认四档止盈为 `1.5%/15%`、`2.2%/10%`、`3.5%/10%`、`4%/10%`（激活收益率 / 峰值回撤比例）。

## Gate TestNet smoke CLI

CLI 永远不接收 API Key 或 Secret 参数，只会读取数据库中已验证、已加密且用途为 `trading` 的 TestNet 连接。默认命令只执行 GET 预检，输出不会包含余额、仓位金额、行情价格或凭据：

```bash
docker compose run --rm --no-deps api \
  python -m app.cli.testnet_smoke \
  --connection-id 1 \
  --strategy-id 1
```

产生 TestNet 写入必须同时提供 `--execute`、`--yes`、明确的 `--symbol`、`--max-contracts` 和 `--max-notional-usdt`。以下只是命令格式示例，数值必须根据目标合约的最小张数与合约乘数单独设定：

```bash
docker compose run --rm --no-deps api \
  python -m app.cli.testnet_smoke \
  --connection-id 1 \
  --strategy-id 1 \
  --execute --yes \
  --symbol BTC_USDT \
  --side long \
  --max-contracts 1 \
  --max-notional-usdt 20 \
  --max-quote-age-seconds 5 \
  --max-slippage 0.01
```

写入流程固定为：核对双向全仓与杠杆 → 仅开交易所最小张数 → 查询订单、成交和仓位 → 创建一张 reduce-only 条件市价单 → 查询并撤销；如果条件单在撤销前意外触发，则改为查询子订单、成交和剩余仓位 → 最终用 reduce-only 市价单清理 → 确认仓位为零。名义价值上限按 `最新价 × 合约乘数 × 最小张数 × (1 + 最大滑点)` 的最坏成交边界核算。条件单不能保证绝不触发。任何写入结果 unknown、查询冲突或仓位无法证明时，CLI 会立即停止后续自动写入并保留 `error` run，必须依据审计记录和 Gate 页面人工恢复；不会盲目重试 POST/DELETE。

Smoke CLI 只用于最小化 TestNet 连通性与订单生命周期检查，不会启动量化策略，也不能替代常驻执行 Worker 的恢复、对账和风控流程。

## 执行 Worker

Compose 包含独立的 `worker` 服务，默认 `EXECUTION_WORKER_ENABLED=false`。正式环境需先配置明确的执行模式和安全边界，再启用 Worker。`legacy_polling` 使用唯一策略 ID；`group_shadow` 和 `group_websocket` 使用唯一策略组 ID。

```bash
EXECUTION_WORKER_ENABLED=true
EXECUTION_MODE=live
LIVE_TRADING_ACK=GATE_LIVE_REAL_FUNDS
LIVE_ALLOWED_CONTRACTS=BTC_USDT,ETH_USDT,SOL_USDT
LIVE_RUNTIME_MODE=group_websocket
LIVE_GROUP_ID=1
# 同时设置 LIVE_MAX_LEVERAGE、LIVE_MAX_BASE_MARGIN_USDT、
# LIVE_MAX_ORDER_CONTRACTS、LIVE_MAX_STRATEGY_MARGIN_USDT
docker compose up --build -d market-engine api worker web
```

分组 Worker 启动后先核对连接身份、权限、合约白名单、杠杆和资金上限，再逐币种恢复普通订单、逐笔成交、本地批次、循环状态和未完成意图；启动边界若仍有活动的旧条件单会拒绝切换。任何身份不一致、未知订单、成交数量无法证明、仓位账本不一致、行情过期或唯一租约丢失都会停止写入，不会盲目重发不确定请求。

首页 Worker 卡片区分未启用、离线、启动、恢复核对、运行、暂停和异常。在线状态同时要求数据库心跳新鲜且唯一租约未过期。仓位变化、身份/范围/模式异常、连续 REST 失败、订单冲突、连接恢复和租约丢失等事件会经过脱敏后进入 PushPlus 出站箱。

### Rust 行情策略引擎

Compose 的 `market-engine` 是 release-only、非 root 容器，只挂载独立 Unix socket 卷，不挂载 SQLite，也不接收 `APP_MASTER_KEY`、Gate API Key 或 Secret。Worker 对该卷为只读挂载；API/Web 不接触它。`.env` 通过 `MARKET_ENGINE_MODE=python|shadow|rust` 明确选择决策模式，并通过 `MARKET_ENGINE_EVALUATION_MODE=event_driven|micro_batch` 选择 Rust 求值方式；`event_driven` 为默认模式，逐条 BBO 即时求值，`micro_batch` 仅作为显式配置的 100 ms 回滚模式。二进制、Compose 缺省值和 `.env.example` 均默认使用 `event_driven`；已有 `.env` 的显式旧值仍需在部署时更新。`python` 保持原路径，`shadow` 仍由 Python 唯一下单并严格比对 Rust 候选，`rust` 才由 Rust 产生候选并经 Python 安全校验后提交。任何 Rust 断开、健康超时、代际/版本缺口、队列溢出或未知下单结果都会停写，不会自动回退到另一条决策路径。

仓位审计每秒合并刷新一次，不进入行情热路径；页面显示 Rust mode/status、WS generation、即时求值与队列延迟、BBO、补仓/止盈峰值与回调，以及策略组唯一目标的币种、方向、当前价格层级、冻结完整首仓、真实剩余仓位、回补缺口、GTC 价格和订单状态。每个来源明确标记为“同向聚合”“同币种跨仓聚合”或“跨币种聚合”；只有第三种显示两腿组合盈亏。部署必须先关闭执行栅栏完成仓位/订单核对，并保留切回 `micro_batch` 与上一镜像的回滚路径；完整门槛见 [Rust 行情策略引擎上线与回滚手册](docs/runbooks/rust-market-engine-rollout.md)。

事件驱动健康帧上线期间，Python 控制端严格接受两套完整字段集：旧版微批健康帧会被规范化为 `micro_batch`，新版事件健康帧按完整新字段校验，缺字段、混合字段或未知字段仍会停写。分阶段部署必须先升级兼容两套字段的 Python 控制端，再升级 Rust；单独回滚 Rust 或整体恢复上一镜像都不会因健康字段差异误触发协议故障。

## 统一聚合目标与同币种模式

系统在同一策略组内对每个已启用币种的多、空方向分别计算“当前价格层级”：多仓使用 bid、空仓使用 ask，先统计当前真实浮亏批次，再从最后一次补仓成交价沿尚未成交的补仓间距递推理论边界。即使价格单边穿过补仓线但尚未回调成交，穿过的边界也计入层级。全组只保留层级最深的一个币种方向作为聚合目标；并列时优先保留原目标，否则使用持久化随机结果。目标或层级变化时，旧峰值作废并按当前行情重新追踪。

设目标当前价格层级为 `N`、冻结完整滚动首仓张数为 `Qt`，同向和同币种跨仓的目标计划张数均为 `round_step(Qt ÷ (2 × N))`，按目标合约步长四舍五入且最低 1 张。即使该方向只剩一个不完整首仓，监控计算仍使用冻结完整张数和参考价；实际平仓绝不会超过 Gate 已确认的真实库存，并按最老批次向后递补。

同向聚合使用 `(源尾仓张数 × 源价 + 目标张数 × 首仓参考价) ÷ 总张数` 得到虚拟价，只发一笔 reduce-only 市价 IOC；同币种跨仓使用带方向符号的净仓虚拟价，在净张数大于 0 且虚拟价为正时追踪，并分别发送两笔 reduce-only 市价 IOC。这两种模式都按虚拟价收益率执行原有四档移动止盈，不计算跨币种两腿组合盈亏。非目标方向不会再单独聚合自己的首仓。

目标首仓部分成交后，系统立即按“冻结完整张数－真实剩余张数”在冻结参考价创建普通 Gate `tif=gtc` 限价开仓单；它不是 Gate 条件单，也不是触价后再发市价单。下次减仓前先撤销并核对该 GTC，把撤单竞态中的真实成交计入后再重新规划。首仓完全聚合掉后不再回补，自动晋升下一批次；计划仍有剩余时继续从更老到更新的真实批次扣减。

## 跨币种聚合与共享 WebSocket

跨币种聚合只在同一个 Gate 交易账户、同一个策略组内工作，并直接复用上节的全组唯一当前价格层级目标，不再独立选择另一目标。目标改变或理论层级变化时，仍处于追踪阶段的组合立即切换并从零重新计算收益率；已经准备或开始提交的两腿冻结，不再改目标。

目标聚合份额固定为 `1 ÷ (2 × 目标当前价格层级 N)`。系统先用源尾仓的固定成交张数、合约乘数和固定成交价计算入场名义价值，再乘该份额；所得 USDT 价值按目标滚动首仓冻结参考价和目标合约乘数换算为张数，依目标合约步长四舍五入且最低 1 张。份额与源币种的方向、层数无关，实时市价不参与数量换算。若目标币种最小 1 张的名义价值大于或等于源尾仓名义价值，该尾仓不进入跨币种追踪。

只有跨币种模式计算“源尾仓真实浮动盈亏 + 目标首仓份额虚拟参考盈亏”，分母只使用源尾仓固定入场名义价值。多仓平仓价取 bid，空仓平仓价取 ask。达到策略组四档止盈后，由源币种执行器先提交源尾仓 reduce-only 市价 IOC，再提交目标份额 reduce-only 市价 IOC；实际成交按目标币种现有批次从旧到新扣减。网页显示跨币种组合盈亏、唯一目标、当前价格层级、份额和张数，不显示跨币种虚拟聚合价。

共享 WebSocket 只负责账户行情和私有成交汇集，各币种仍由独立串行执行器处理。暂停补仓不会阻止该币种空仓后的新首仓；“仅退出”会阻止所有新开仓但继续止盈和平仓。断线恢复时，本地补仓触发若已经严重越价会等待价格回穿后再触发，防止重连瞬间追单。

公共行情先通过有界 FIFO 逐 tick 进入内存阈值检查，再只保留最新非触发快照；私有订单、成交和仓位事件采用独立的有界无损 FIFO，任一队列满时策略组都会安全隔离。跨币种组合盈亏使用预计算线性系数更新，活动批次成本价边界被穿越时立即重选目标；未跨阈值时，每个策略组最多每 100 毫秒执行一次数据库安全复核。可重建的跨币种盈亏和峰值最多每秒落库一次，并在关停前强制刷新。真正触发下单前仍会重新校验 200 毫秒入口报价年龄、配置版本、仓位版本和 Hub 独立单调序列，并先持久化幂等意图。

提交或部署行情热路径改动前，应运行 2 倍捕获速率回放性能门。基准使用固定 60 秒、3,001 条（约 50 条/秒）的脱敏代表性公开行情，按墙钟节奏由独立生产者和消费者完整经过解码、入口时间戳、公共 FIFO、Hub、阈值引擎和候选复核；输出同时包含全部事件的热路径延迟、候选端到端延迟、队列等待和最大积压，并用固定黄金文件核对候选类型、合约、Hub 序列和触发身份。任一热路径或候选 `p99` 超过 100 毫秒时返回非零退出码：

```bash
PYTHONPATH=backend python -m app.cli.market_replay_benchmark \
  --capture backend/tests/fixtures/live_group_market_capture.ndjson \
  --speed 2 \
  --max-p99-ms 100
```

实盘晋级门为：四币种 Worker 连续 30 分钟平均 CPU 不高于 25%，没有 `STREAM_STALE`、`STREAM_DISCONNECTED`、`STREAM_CALLBACK`，私有队列深度不超过容量的 25%，且本地仓位与 Gate 一致。未达到任一门槛时保持影子模式，不启用更多币种；只有 Python 路径仍无法达到 CPU 或 p99 门槛时才评估只读 Rust 公共行情侧车。

策略组中新加入的币种默认关闭首仓加倍；其单边首仓名义价值为 `首单保证金 × 杠杆`。该默认值只作用于新建币种，不追溯修改已经运行的旧币种。

## 一键启动

要求 Docker 与 Docker Compose。

```bash
cp .env.example .env
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

把生成值填入 `.env` 的 `APP_MASTER_KEY`，然后启动：

```bash
docker compose up --build -d
```

浏览器打开 <http://127.0.0.1:8080>，首次访问会要求创建本地管理员。

查看状态或停止：

```bash
docker compose ps
docker compose logs -f
docker compose down
```

SQLite 数据保存在 Docker 命名卷 `gate_quant_data`。务必备份 `.env` 中的 `APP_MASTER_KEY`；丢失后已保存的 Gate 凭据无法解密。

## PushPlus 推送

登录网页后从“推送设置”配置 PushPlus Token、总开关、交易异常/网络恢复/风险告警/服务故障四类开关，以及 1～60 分钟的同类事件静默期。Token 使用 `APP_MASTER_KEY` 加密后写入数据库；读取接口和页面只显示尾部掩码，留空保存表示保留原 Token。测试按钮只把测试事件写入本地队列，页面显示“已入队”不代表手机已经收到。

业务组件只负责在数据库事务中写入经过脱敏的通知事件，不等待 PushPlus 网络请求。后台调度器独立领取并发送：PushPlus 返回 `code=200` 时只记录为 `accepted`（服务端已受理），不宣称 APP 已送达或用户已读；可重试错误从本次网络请求结束起在 10 秒、30 秒后重试，最多尝试 3 次。调度循环会持续回收超过 60 秒仍处于发送中的中断记录。PushPlus 超时、拒绝或客户端异常只改变通知记录，不改变交易状态。

静默期内若第一条尚未发送，重复事件会合并进该待发记录；若第一条已经领取或结束，则创建一条延迟到静默期结束的后续记录并累计重复次数，不修改已经发送的正文或流水号。测试消息绕过去重，因此每次点击都对应一条新的待发记录。

活跃出站箱最多保留 10,000 条 `pending/retry/dispatching` 记录。达到上限时只允许淘汰最早、尚未发送且被事件创建方显式标为可淘汰的测试/恢复记录；交易异常和风险告警在应用与数据库两层均禁止标为可淘汰。没有可安全淘汰的记录时拒绝新事件并增加数据库中的本地丢弃计数，交易事务仍继续。结束状态作为历史记录保留，不计入活跃容量。

`.env` 中的 `NOTIFICATION_DISPATCH_ENABLED=false` 可停止后台发送而保留待处理记录；`NOTIFICATION_DISPATCH_INTERVAL_SECONDS` 的允许范围为 0.1～60 秒，默认 1 秒；`PUSHPLUS_TIMEOUT_SECONDS` 独立于 Gate 超时，范围为大于 0 且不超过 30 秒，默认 10 秒。网页总开关关闭后不再创建新通知。PushPlus APP 通道请求格式以其[官方发送消息接口](https://www.pushplus.plus/doc/guide/api.html)为准。

观察 Worker 已接入身份/范围/模式异常、REST 连续失败、WebSocket 断开与恢复、租约丢失和 Worker 恢复事件，并提供心跳离线检测。尚未存在的自动交易执行器自然没有真实下单、成交或风险处置事件；测试推送只能验证配置与发送链路，不能证明自动量化交易已经启用。

## 数据库升级与备份

迁移会保留现有管理员、连接、策略和审计数据，但升级前仍必须同时备份数据库与 `.env`。数据库使用 WAL 模式，直接复制主 `.db` 文件可能遗漏尚未 checkpoint 的已提交事务；备份必须使用 SQLite 在线备份接口。所有升级必须调用应用的 `Database.migrate()`，它负责识别并 stamp 完整的一期未版本化数据库、校验已版本化结构并在事务内升级；不要把裸 `alembic upgrade` 当作运维入口。

### 本地目录部署

先停止本地 API、观察 Worker 和其他所有可能写数据库的进程。将 `OFFSITE_BACKUP_DIR` 指向已挂载的独立存储或异地主机文件系统；以下脚本用受限权限创建独立备份，重新以只读方式打开、执行完整性检查、恢复到另一个数据库，并逐字节核对异地副本：

```bash
set -euo pipefail
umask 077

SOURCE_DB="$PWD/data/gate_quant.db"
: "${OFFSITE_BACKUP_DIR:?set OFFSITE_BACKUP_DIR to mounted external or off-host storage}"
BACKUP_DIR="${BACKUP_DIR:-$PWD/backups}"
BACKUP_NAME="gate_quant.$(date +%Y%m%d-%H%M%S).db"
BACKUP_DB="$BACKUP_DIR/$BACKUP_NAME"
OFFSITE_BACKUP="$OFFSITE_BACKUP_DIR/$BACKUP_NAME"
RESTORE_PROBE="$BACKUP_DIR/.restore-probe.$BACKUP_NAME"
install -d -m 700 "$BACKUP_DIR" "$OFFSITE_BACKUP_DIR"
test "$BACKUP_DIR" != "$OFFSITE_BACKUP_DIR"
test ! -e "$BACKUP_DB"
test ! -e "$OFFSITE_BACKUP"
test ! -e "$RESTORE_PROBE"

python3 - "$SOURCE_DB" "$BACKUP_DB" "$RESTORE_PROBE" <<'PY'
import os
from pathlib import Path
import sqlite3
import sys

source_path = Path(sys.argv[1]).resolve()
backup_path = Path(sys.argv[2]).resolve()
restore_path = Path(sys.argv[3]).resolve()
if not source_path.is_file():
    raise SystemExit(f"source database does not exist: {source_path}")
if backup_path.exists() or restore_path.exists():
    raise SystemExit("refusing to overwrite backup or restore probe")

source_uri = source_path.as_uri() + "?mode=ro"
with sqlite3.connect(source_uri, uri=True) as source:
    source.execute("PRAGMA busy_timeout=5000")
    with sqlite3.connect(backup_path) as backup:
        source.backup(backup)
os.chmod(backup_path, 0o600)

def inspect_database(path: Path) -> set[str]:
    with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as connection:
        result = connection.execute("PRAGMA integrity_check").fetchall()
        tables = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
    if result != [("ok",)] or not {"users", "strategy_configs"} <= tables:
        raise SystemExit(f"database verification failed for {path}: {result!r}")
    return tables

backup_tables = inspect_database(backup_path)
with sqlite3.connect(backup_path.as_uri() + "?mode=ro", uri=True) as source:
    with sqlite3.connect(restore_path) as restored:
        source.backup(restored)
os.chmod(restore_path, 0o600)
if inspect_database(restore_path) != backup_tables:
    raise SystemExit("restore rehearsal table set differs from backup")
print(f"backup and restore rehearsal verified: {backup_path}")
PY

install -m 600 "$BACKUP_DB" "$OFFSITE_BACKUP"
cmp --silent "$BACKUP_DB" "$OFFSITE_BACKUP"
```

确认 `BACKUP_DB`、`RESTORE_PROBE` 和 `OFFSITE_BACKUP` 均保留，并把 `.env` 加密复制到独立存储且实际读取核对后，才可使用当前应用的受保护迁移入口：

```bash
set -euo pipefail
export DATABASE_URL='sqlite:///./data/gate_quant.db'
PYTHONPATH=backend python3 - <<'PY'
from app.core.config import Settings
from app.core.database import Database

settings = Settings()
database = Database(settings.database_url)
database.migrate()
with database.engine.connect() as connection:
    revision = connection.exec_driver_sql(
        "SELECT version_num FROM alembic_version"
    ).scalar_one()
if revision != "20260831_24":
    raise SystemExit(f"unexpected database revision: {revision}")
print(f"database revision: {revision}")
PY
```

### Docker Compose 命名卷部署

Docker Compose 数据位于命名卷，不能只复制仓库里的 `data/`。下面是完整的 fail-fast 升级流程。执行前将 `OFFSITE_BACKUP_DIR` 指向已挂载的独立存储或异地主机文件系统；`api` 和观察 `worker` 都会写入运维状态，因此必须同时停止，不能遗漏任何 writer。

```bash
set -euo pipefail
umask 077

: "${OFFSITE_BACKUP_DIR:?set OFFSITE_BACKUP_DIR to mounted external or off-host storage}"
BACKUP_DIR="${BACKUP_DIR:-$PWD/backups}"
BACKUP_FILE="gate_quant.$(date +%Y%m%d-%H%M%S).db"
HOST_BACKUP="$BACKUP_DIR/$BACKUP_FILE"
OFFSITE_BACKUP="$OFFSITE_BACKUP_DIR/$BACKUP_FILE"
RESTORE_PROBE="$BACKUP_DIR/.restore-probe.$BACKUP_FILE"
VOLUME_BACKUP="/data/.$BACKUP_FILE.pending-verification"

install -d -m 700 "$BACKUP_DIR" "$OFFSITE_BACKUP_DIR"
test "$BACKUP_DIR" != "$OFFSITE_BACKUP_DIR"

docker compose stop api worker

# This runs before image rebuild, so it uses the existing API image and named volume.
docker compose run --rm --no-deps --pull never -T api python - "$VOLUME_BACKUP" <<'PY'
import os
from pathlib import Path
import sqlite3
import sys

source_path = Path("/data/gate_quant.db")
backup_path = Path(sys.argv[1])
if not source_path.is_file():
    raise SystemExit("source database is missing from the named volume")
if backup_path.exists():
    raise SystemExit(f"refusing to overwrite volume backup: {backup_path}")
with sqlite3.connect(source_path.resolve().as_uri() + "?mode=ro", uri=True) as source:
    source.execute("PRAGMA busy_timeout=5000")
    with sqlite3.connect(backup_path) as backup:
        source.backup(backup)
os.chmod(backup_path, 0o600)
with sqlite3.connect(backup_path.resolve().as_uri() + "?mode=ro", uri=True) as verified:
    result = verified.execute("PRAGMA integrity_check").fetchall()
if result != [("ok",)]:
    raise SystemExit(f"volume backup verification failed: {result!r}")
PY

# Container status stays on stderr; stdout carries only database bytes.
docker compose run --rm --no-deps --pull never -T api python - "$VOLUME_BACKUP" >"$HOST_BACKUP" <<'PY'
from pathlib import Path
import sys

with Path(sys.argv[1]).open("rb") as source:
    while chunk := source.read(1024 * 1024):
        sys.stdout.buffer.write(chunk)
PY
chmod 600 "$HOST_BACKUP"

# Open the host copy, run integrity_check, and restore it into a separate probe DB.
python3 - "$HOST_BACKUP" "$RESTORE_PROBE" <<'PY'
import os
from pathlib import Path
import sqlite3
import sys

backup_path = Path(sys.argv[1]).resolve()
restore_path = Path(sys.argv[2]).resolve()
if restore_path.exists():
    raise SystemExit(f"refusing to overwrite restore probe: {restore_path}")

def inspect_database(path: Path) -> set[str]:
    with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as connection:
        result = connection.execute("PRAGMA integrity_check").fetchall()
        tables = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
    if result != [("ok",)] or not {"users", "strategy_configs"} <= tables:
        raise SystemExit(f"database verification failed for {path}: {result!r}")
    return tables

source_tables = inspect_database(backup_path)
with sqlite3.connect(backup_path.as_uri() + "?mode=ro", uri=True) as source:
    with sqlite3.connect(restore_path) as restored:
        source.backup(restored)
os.chmod(restore_path, 0o600)
if inspect_database(restore_path) != source_tables:
    raise SystemExit("restore rehearsal table set differs from backup")
print(f"host backup and restore rehearsal verified: {backup_path}")
PY

# Confirm the external/off-host copy byte-for-byte before cleaning the volume copy.
install -m 600 "$HOST_BACKUP" "$OFFSITE_BACKUP"
cmp --silent "$HOST_BACKUP" "$OFFSITE_BACKUP"

docker compose run --rm --no-deps --pull never -T api python - "$VOLUME_BACKUP" <<'PY'
from pathlib import Path
import sys

Path(sys.argv[1]).unlink()
PY

docker compose build api web

# The newly built API image performs the only supported upgrade path.
docker compose run --rm --no-deps --pull never -T api python - <<'PY'
from app.core.config import Settings
from app.core.database import Database

settings = Settings()
database = Database(settings.database_url)
database.migrate()
with database.engine.connect() as connection:
    revision = connection.exec_driver_sql(
        "SELECT version_num FROM alembic_version"
    ).scalar_one()
if revision != "20260831_24":
    raise SystemExit(f"unexpected database revision: {revision}")
print(f"database revision: {revision}")
PY

docker compose up -d
docker compose ps

HEALTH_URL="${HEALTH_URL:-http://127.0.0.1:8080/api/health/ready}"
python3 - "$HEALTH_URL" <<'PY'
import json
import sys
import urllib.request

with urllib.request.urlopen(sys.argv[1], timeout=10) as response:
    payload = json.load(response)
if response.status != 200 or payload.get("status") != "ready":
    raise SystemExit(f"readiness check failed: {payload!r}")
print(payload)
PY

# Re-run protected validation against the started database and report current revision.
docker compose run --rm --no-deps --pull never -T api python - <<'PY'
from app.core.config import Settings
from app.core.database import Database

settings = Settings()
database = Database(settings.database_url)
database.migrate()
with database.engine.connect() as connection:
    revision = connection.exec_driver_sql(
        "SELECT version_num FROM alembic_version"
    ).scalar_one()
if revision != "20260831_24":
    raise SystemExit(f"post-start revision check failed: {revision}")
print(f"post-start database revision: {revision}")
PY
```

`HOST_BACKUP`、`OFFSITE_BACKUP` 和恢复演练文件不得在验收完成前删除。`docker compose down` 会保留命名卷；`docker compose down -v` 会删除数据库卷。**没有通过 SQLite 完整性检查、恢复演练和异地副本核对时，禁止执行 `docker compose down -v`。**

### 从旧条件单模式切换到策略组 WebSocket

该切换会改变实盘订单触发方式，必须使用上面的在线备份流程，不能在运行中的数据库上直接拉代码重启：

1. 记录当前 Git SHA、容器镜像 ID、Compose 状态、Worker 心跳、Gate 与本地多空持仓、普通委托、条件委托和状态未知的执行意图。
2. 停止 `worker` 和所有会写数据库的 API 进程；完成 SQLite `integrity_check`、独立恢复演练和异地副本逐字节核对。
3. 拉取指定已审核提交并构建镜像；使用应用 `Database.migrate()` 升级，确认唯一 Alembic 版本为 `20260831_24`，不要裸跑 Alembic。
4. 核对迁移生成的策略组及币种。先将 `LIVE_RUNTIME_MODE=group_shadow`、`LIVE_GROUP_ID=<目标组>`，保持旧 Worker 停止，启动新 Worker 进行只读 WS 演练；影子模式会记录目标选择与追踪计算，但不会建立执行通道或向 Gate 写订单。
5. 对照 Gate 检查行情时效、浮亏层数、目标币种、目标层数、比例、张数和预计收益率。然后停止影子 Worker。
6. 逐一证明旧条件单属于本策略，查询其子订单与成交后再撤销；任何归属或终态不明的订单都必须人工处理。确认数据库中没有活动的 `price_triggered` 委托，否则分组 Worker 会拒绝启动。
7. 将目标组/币种置为启动请求，设置 `LIVE_RUNTIME_MODE=group_websocket`，启动 Worker。核对共享 WS 心跳、各币种状态、Gate/本地多空仓一致、没有无法解释的普通委托、没有新建 Gate 条件单，并在网页检查分组仓位与审计。
8. 至少完成一次受控 Worker 重启，确认未完成的两腿按持久化 client tag 与成交恢复且不会重复 POST。安全条件允许时，再用最小张数验证一次本地触发路径。

回滚时先停止新 Worker，恢复切换前 Git SHA/镜像和 `.env`，再从已经验证的迁移前备份恢复数据库；复查 `integrity_check` 后才启动旧版服务。保留旧镜像、配置和异地备份直至观察期结束。**回滚不得使用 `docker compose down -v`，也不得手工修改持仓账本、订单状态或 Alembic 版本号。**

## Gate API Key 要求

1. 创建 Gate APIv4 **主账户** Key。
2. 仅看余额/行情的连接选择“只读”用途：开启永续合约（`futures`）只读权限，其他已启用权限也必须为只读。
3. 自动执行或 smoke CLI 使用的连接选择“交易”用途，永续合约权限必须读写；正式环境还必须配置固定 IP 白名单和应用侧实盘硬上限。
4. 不要授予提现、钱包或现货写权限；推荐配置服务器固定 IP 白名单。
5. 正式环境 Key 与 TestNet Key 不能混用；首次实盘启用前应先在 TestNet 完成恢复、下单、撤单、成交与平仓验收。

Gate 当前官方地址和权限说明见 [APIv4 文档](https://www.gate.com/docs/developers/apiv4/en/)；主账户 Key 权限结构见 [Account API](https://www.gate.com/docs/developers/apiv4/en/account/)。

## 本地开发与验证

后端：

```bash
cd backend
python3 -m pip install --user -e '.[dev]'
APP_MASTER_KEY='你的Fernet密钥' DATABASE_URL='sqlite:///./dev.db' uvicorn app.main:app --reload
python3 -m pytest tests -q
```

前端：

```bash
cd frontend
npm ci
npm run dev
npm test -- --run
npm run build
```

开发模式下 Vite 会把 `/api` 代理到 `127.0.0.1:8000`。生产容器由 Nginx 提供网页并代理同源 API。

## 风险与适用边界

本系统能够连接正式合约账户并自动创建、撤销和平仓，但不承诺盈利，也不能消除单边行情、跳空、流动性不足、滑点、资金费、网络中断、交易所限频或强平风险。网页预算用于约束策略名义规模，不等同于交易所实时维持保证金或强平价格计算。

条件触发后的市价成交只能提高成交概率，不能保证成交价格；两条跨方向平仓腿也不能在交易所侧形成原子事务。系统通过先持久化意图、逐笔成交对账、幂等分配、未知状态停写和启动恢复降低风险，但任何无法证明的交易所状态仍需人工核对。正式运行前必须设置最小权限 API Key、固定 IP 白名单、独立资金账户、保守硬上限和可恢复数据库备份。
