# 运维、升级与执行细则

本文档汇总本系统的生产运维、SQLite WAL 在线备份与恢复演练、旧条件单模式切换至策略组 WebSocket、TestNet Smoke CLI 以及 PushPlus 通知出站箱的完整规范。

---

## 一、Gate TestNet Smoke CLI

CLI 永远不接收 API Key 或 Secret 参数，只会读取数据库中已验证、已加密且用途为 `trading` 的 TestNet 连接。默认命令只执行 `GET` 预检，输出不会包含余额、仓位金额、行情价格或凭据：

```bash
docker compose run --rm --no-deps api \
  python -m app.cli.testnet_smoke \
  --connection-id 1 \
  --strategy-id 1
```

产生 TestNet 写入必须同时提供 `--execute`、`--yes`、明确的 `--symbol`、`--max-contracts` 和 `--max-notional-usdt`（以下仅为命令格式示例，数值须按目标合约最小张数与合约乘数单独设定）：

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

写入流程固定为：核对双向全仓与杠杆 → 仅开交易所最小张数 → 查询订单、成交和仓位 → 创建一张 reduce-only 条件市价单 → 查询并撤销（若撤销前触发，则改为查询子订单、成交和剩余仓位）→ 最终用 reduce-only 市价单清理 → 确认仓位为零。名义价值上限按 `最新价 × 合约乘数 × 最小张数 × (1 + 最大滑点)` 的最坏边界核算。

任何写入结果未知、查询冲突或仓位无法证明时，CLI 立即停止后续自动写入并保留 `error` run，必须依据审计记录与 Gate 页面人工恢复；不会盲目重试 `POST/DELETE`。Smoke CLI 仅用于最小化连通性与订单生命周期检查，不会启动动态网格策略，也不能替代常驻执行 Worker 的恢复、对账与风控流程。

---

## 二、PushPlus 推送出站箱规范

登录网页后从“推送设置”配置 PushPlus Token、总开关、交易异常 / 网络恢复 / 风险告警 / 服务故障四类开关，以及 `1～60` 分钟同类事件静默期。Token 经 `APP_MASTER_KEY` 加密落库；界面与读取接口只显示尾部掩码，留空保存保留原值。测试按钮只将事件写入本地出站箱，“已入队”不代表手机已送达。

- **异步解耦**：业务事务只写入脱敏通知事件，不等待 PushPlus 网络请求。后台调度器独立领取发送：返回 `code=200` 记录为 `accepted`（服务端受理）；可重试错误在本次请求结束后 `10s`、`30s` 重试，最多 3 次；调度循环持续回收超过 `60s` 仍处于 `dispatching` 的中断记录。通知超时或异常不影响交易状态。
- **静默期合并**：静默期内若首条尚未发送，重复事件合并进待发记录；若首条已领取或结束，则创建延迟至静默期结束的后续记录并累计重复次数，不篡改已发送正文或流水号。测试消息绕过去重。
- **容量上限与淘汰策略**：活跃出站箱上限 `10,000` 条 `pending/retry/dispatching` 记录。满载时仅允许淘汰最早、未发且显式标为可淘汰的测试/恢复记录；交易异常与风险告警在应用和数据库两层均禁止淘汰。无可淘汰记录时拒绝新事件并累加本地丢弃计数，交易事务正常继续。
- **环境变量**：`NOTIFICATION_DISPATCH_ENABLED=false` 可停发保留待处理记录；`NOTIFICATION_DISPATCH_INTERVAL_SECONDS` 范围 `0.1～60s`（默认 `1s`）；`PUSHPLUS_TIMEOUT_SECONDS` 范围 `(0, 30]s`（默认 `10s`）。请求格式以 [PushPlus 官方发送消息接口](https://www.pushplus.plus/doc/guide/api.html) 为准。

> 注：若部署在只读 `observer` 模式，仅产生身份/范围/模式异常、REST 连续失败、WebSocket 断连恢复、租约丢失与心跳离线告警；自动交易执行事件仅在 `EXECUTION_WORKER_ENABLED=true` 且实盘 Worker 正常运行后产生。

---

## 三、数据库升级与 SQLite WAL 在线备份

迁移会保留既有管理员、连接、策略与审计数据，但升级前**必须同时备份数据库与 `.env`（含 `APP_MASTER_KEY`）**。数据库使用 WAL 模式，直接复制 `.db` 文件可能遗漏未 checkpoint 的已提交事务，必须使用 SQLite 在线备份接口。所有升级必须调用应用入口 `Database.migrate()`，禁止将裸 `alembic upgrade` 当作运维入口。

### 1. 本地目录部署备份与升级

先停止本地 API、Worker 及所有可能写库的进程，并将 `OFFSITE_BACKUP_DIR` 指向已挂载的独立存储或异地文件系统：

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

确认备份、恢复演练与异地 `.env` 副本全部核对无误后，执行受保护迁移入口：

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
if revision != "20260825_19":
    raise SystemExit(f"unexpected database revision: {revision}")
print(f"database revision: {revision}")
PY
```

### 2. Docker Compose 命名卷部署备份与升级

Docker Compose 数据保存在命名卷 `gate_quant_data`，不能只复制仓库内的 `data/`。执行前须同时停止 `api` 和 `worker`：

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

docker compose run --rm --no-deps --pull never -T api python - "$VOLUME_BACKUP" >"$HOST_BACKUP" <<'PY'
from pathlib import Path
import sys

with Path(sys.argv[1]).open("rb") as source:
    while chunk := source.read(1024 * 1024):
        sys.stdout.buffer.write(chunk)
PY
chmod 600 "$HOST_BACKUP"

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

install -m 600 "$HOST_BACKUP" "$OFFSITE_BACKUP"
cmp --silent "$HOST_BACKUP" "$OFFSITE_BACKUP"

docker compose run --rm --no-deps --pull never -T api python - "$VOLUME_BACKUP" <<'PY'
from pathlib import Path
import sys

Path(sys.argv[1]).unlink()
PY

docker compose build api web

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
if revision != "20260825_19":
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
```

> `HOST_BACKUP`、`OFFSITE_BACKUP` 和恢复演练文件在验收完成前不得删除。`docker compose down` 保留命名卷；**未完成完整性检查、恢复演练与异地核对前，严禁执行 `docker compose down -v`。**

---

## 四、从旧条件单模式切换至策略组 WebSocket

该切换会改变实盘订单触发方式，不能在运行中的数据库上直接拉代码重启：

1. 记录当前 Git SHA、容器镜像 ID、Compose 状态、Worker 心跳、Gate 与本地多空持仓、普通委托、条件委托和状态未知的执行意图。
2. 停止 `worker` 和所有写库 API 进程；执行上述 SQLite `integrity_check`、独立恢复演练与异地副本逐字节核对。
3. 拉取已审核提交并构建镜像；通过 `Database.migrate()` 升级并确认唯一 Alembic 版本为 `20260825_19`。
4. 核对迁移生成的策略组与币种。将 `LIVE_RUNTIME_MODE=group_shadow`、`LIVE_GROUP_ID=<目标组>`，启动新 Worker 进行只读影子演练（记录目标选择与追踪计算，不写任何订单）。
5. 对照 Gate 检查行情时效、浮亏层数、目标币种、参考层数、份额、张数和预计收益率，核对无误后停止影子 Worker。
6. 逐一证明既有旧条件单归属本策略，查询子订单与成交后撤销；归属或终态不明的委托必须人工处理。确认数据库中无活动 `price_triggered` 委托（否则分组 Worker 拒绝启动）。
7. 将目标组/币种置为启动请求，切换 `LIVE_RUNTIME_MODE=group_websocket` 并启动 Worker。核对共享 WS 心跳、各币种状态、Gate/本地持仓一致、无新建条件单。
8. 至少完成一次受控 Worker 重启，确认未完成两腿按持久化 client tag 与成交恢复且不重复 `POST`；安全条件下用最小张数验证一次本地触发路径。

**回滚规范**：先停止新 Worker，恢复切换前 Git SHA / 镜像与 `.env`，再从已验证备份恢复数据库并复查 `integrity_check` 后启动旧服务。禁止使用 `docker compose down -v`，禁止手工修改持仓账本、订单状态或 Alembic 版本号。
