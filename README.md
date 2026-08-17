# Gate 多空双开量化控制台

当前可运行版本提供 Gate APIv4 只读数据、多空双开策略配置、一个严格受限的 TestNet 合约 smoke CLI，以及默认关闭的 TestNet 只观察 Worker。网页和观察 Worker 都不会下单；只有显式命令行入口在全部安全开关同时满足时，才能发出最小 TestNet 测试订单。正式盘写入始终禁用。

## 已实现

- 本地管理员初始化、Argon2 密码校验、HttpOnly 会话与 CSRF 防护
- Gate 正式环境 / TestNet API 连接；API Key 与 Secret 使用 Fernet 加密落库
- 保存前读取 `/account/main_keys`，只接受已启用权限全部为只读且包含 `futures` 的主账户 APIv4 Key
- 账户余额、永续持仓和合约列表只读查询，合约缓存与手动刷新
- 单次 / 循环、多空双开、开仓加倍、杠杆、首单保证金、最大层数等配置
- 30 层回调补仓表和实时最大仓位预算
- 唯一止盈模式：`尾单 + 原始首单 10%` 的组合总盈亏四档移动止盈
- 策略新建、回读编辑、后端校验/预览接口和脱敏审计日志
- Alembic 无损迁移、执行运行/双边轮次/订单/逐笔成交/虚拟批次/幂等意图/worker 租约持久化
- 保证金转张数、回调补仓、滚动基准仓、四档组合移动止盈和预算/MMR 风控纯算法
- 幂等执行仓储：按成交事实重放、组合减仓分配、跨重启状态恢复基础和单 worker 租约
- 响应式网页、Docker Compose 单机部署
- 默认只读的 TestNet smoke CLI；执行模式具有最小张数、最大名义价值、行情年龄和市价滑点四重上限，并持久化专用 run/cycle/order/intent/fill 审计记录
- PushPlus APP 通道设置、加密 Token、持久通知出站箱、静默期去重、后台发送与失败重试
- 单实例 TestNet 观察 Worker：先做只读 REST 恢复核对，再订阅限定的 Gate WebSocket 行情与账户事件，并在网页显示脱敏心跳/故障状态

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

当前阶段只有这个显式 CLI 能写 TestNet。常驻 Worker 已具备唯一租约、启动/断线只读恢复、WebSocket 观察和故障通知，但代码边界不包含建单、撤单或改单权限。仍未完成的执行引擎能力包括自动双腿首单、每秒撤旧挂新循环、单腿失败补偿平仓、逐边独立循环、预算/MMR 运行监控和网页运行控制。不要把 smoke CLI 或观察 Worker 当作已完成的量化执行引擎。

## Gate TestNet 观察 Worker

Compose 包含独立的 `worker` 服务，默认 `EXECUTION_WORKER_ENABLED=false`，因此首次启动时它会安全退出。需要观察已经存在且标记为运行中的 TestNet 策略运行记录时，才把 `.env` 改为：

```bash
EXECUTION_WORKER_ENABLED=true
docker compose up --build -d api worker web
```

Worker 只连接固定地址 `wss://ws-testnet.gate.com/v4/ws/futures/usdt`，地址不能通过环境变量改成正式盘。它先用 GET 请求核对连接身份、权限、双向全仓模式、合约状态和现有仓位，再订阅 `trades`、`tickers`、`orders`、`usertrades`、`positions`、`autoorders`、`balances` 七类事件。恢复和订阅信息仅保存在有界内存快照中，不推进策略轮次、不修改执行订单，也不主动创建运行记录。

首页的 Worker 卡片区分未启用、离线、启动、恢复核对、观察中、暂停和异常。在线状态同时要求数据库心跳新鲜且唯一租约未过期。身份/范围/模式不安全、连续 REST 失败、WebSocket 断开与恢复、租约丢失等事件会经过脱敏后进入 PushPlus 出站箱。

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
if revision != "20260811_11":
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
if revision != "20260811_11":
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
if revision != "20260811_11":
    raise SystemExit(f"post-start revision check failed: {revision}")
print(f"post-start database revision: {revision}")
PY
```

`HOST_BACKUP`、`OFFSITE_BACKUP` 和恢复演练文件不得在验收完成前删除。`docker compose down` 会保留命名卷；`docker compose down -v` 会删除数据库卷。**没有通过 SQLite 完整性检查、恢复演练和异地副本核对时，禁止执行 `docker compose down -v`。**

## Gate API Key 要求

1. 创建 Gate APIv4 **主账户** Key。
2. 仅看余额/行情的连接选择“只读”用途：开启永续合约（`futures`）只读权限，其他已启用权限也必须为只读。
3. smoke CLI 或观察现有交易运行记录的连接选择“交易”用途：只允许 **TestNet**，永续合约权限必须读写，其他业务权限不得获得写权限；观察 Worker 本身仍只发 GET 和订阅请求。
4. 不要授予提现、钱包或现货写权限；推荐配置服务器固定 IP 白名单。
5. 正式环境 Key 与 TestNet Key 不能混用，正式盘交易用途会被系统拒绝。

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

## 当前边界

当前网页仍是“连接 + 参数配置 + 观察状态”控制台，不是可实盘运行的机器人。后台 Worker 只读取已存在的运行记录、执行只读恢复并订阅 TestNet 事件；它没有创建、撤销或修改订单的调用路径，网页也没有创建运行记录或启动自动交易的控制项。界面中的仓位金额仍是静态预算，不包含手续费、资金费、滑点、维持保证金和强平价格动态变化；移动止盈参数也不保证最终成交收益。

下一阶段只从现有 `StrategyRun`、`SideCycle`、`ManagedOrder`、`ExecutionFill`、`ExecutionIntent`、`VirtualBatch`、唯一租约和恢复快照继续，实现自动双腿首单、FOK/条件市价订单生命周期、每秒撤旧挂新、单边独立循环、聚合止盈、失败补偿与动态风控。Gate 适配器不得绕过执行仓储直接写 ORM。网页运行控制、真实下单/成交/风险 PushPlus 事件、正式盘开关和 TestNet 长时间验收仍留在后续阶段；在这些门槛完成前不得启用真实资金交易。
