# Gate 永续合约双向动态网格执行系统

面向 Gate USDT 本位永续合约的**双向动态网格（Dual-Side Dynamic Grid）**自动化执行与风控控制台。

区别于固定价格区间、遇单边行情即破网失效的传统网格，本系统在多空两侧独立维护最高 30 层弹性网格档位，并通过**同向 / 跨向 / 跨币种三级动态库存化解机制**与**四档追踪移动止盈**，在震荡中持续捕捉波段收益、动态削减深层底仓敞口。

> 默认配置仅启用控制台与只读查询，**不开启自动交易**；实盘执行 Worker 必须同时通过连接用途、合约白名单、杠杆/保证金/张数硬上限及实盘确认口令校验后才会写入订单。

---

## 核心特性

- **弹性双向动态网格**：多空双侧独立循环（支持单次 / 连续循环），内置最高 30 层可配置回调间距与倍投阶梯（默认网格累计容量 `105B`，叠加底仓 `1B` 或加倍底仓 `2B`，单边最大预算 `106B / 107B`），支持实时最大仓位预算与保证金预览、运行中底仓保证金热更新。
- **三级动态库存化解 + 四档移动止盈**：默认四档追踪止盈（激活收益率 / 峰值回撤：`1.5% / 15%`、`2.2% / 10%`、`3.5% / 10%`、`4.0% / 10%`）；末端网格可按 `50% ÷ N` 动态打包滚动底仓，支持**同向化解**、**跨向对冲化解**（可运行中安全热切换与收口）以及**多币种策略组协同化解**。
- **多币种共享 WebSocket 热路径**：同一 Gate 账户可组建策略组（网格与止盈模板共用、杠杆与底仓逐币种独立、支持单币启停/仅退出/平仓/动态加币）；单账户共享 WebSocket 汇集报价与私有成交，本地触发后仅提交 `reduce-only` / 普通市价 IOC，不依赖交易所条件单。
- **幂等账本与故障恢复**：单实例数据库租约防脑裂、先落盘幂等意图再发单、按交易所逐笔成交重放对账与跨重启恢复；行情过期、身份冲突、未知订单或租约丢失时自动停写保护。
- **安全治理与告警**：本地管理员 Argon2 认证、HttpOnly 会话与 CSRF 防护；Gate APIv4 主账户 Key 按用途校验权限后以 Fernet 加密落库；提供逐层仓位审计、收益统计与带静默去重、异步重试的 PushPlus 推送。

---

## 系统架构

| 服务 | 技术栈 | 职责 |
|---|---|---|
| `api` | FastAPI + SQLAlchemy 2.0 + Alembic + SQLite (WAL) | 配置管理、Gate 鉴权校验、仓位与收益审计、脱敏日志、PushPlus 异步出站箱 |
| `worker` | Python 独立常驻进程（单实例租约） | 共享 WebSocket Hub、内存热路径阈值引擎、多币种串行执行器、启动对账与故障停写 |
| `web` | React 19 + TypeScript + Vite + Nginx | 策略与策略组编辑器、实时预算预览、Worker 心跳与运行态监控、逐层仓位审计 |

Worker 支持四种运行模式：
- `observer`（默认）：只读状态观察、心跳监测与异常告警，不发单；
- `legacy_polling`：单策略 ID 轮询模式；
- `group_shadow`：策略组只读 WebSocket 影子演练模式（计算化解目标与收益率，不建立写通道）；
- `group_websocket`：策略组共享 WebSocket 实盘执行模式。

---

## 动态网格与仓位化解机制

### 1. 滚动底仓与末端网格打包
每当某侧网格向下（多头）或向上（空头）逐层补仓至当前活动层数 `N` 时，系统并非死等整条网格全部回本，而是将**最新一层盈利尾档**与**滚动底仓的部分份额**打包为一个虚拟组合执行四档追踪止盈：
- 打包比例随深度动态衰减为 **`50% ÷ N`**，按合约步长四舍五入且最低 `1` 张；
- 滚动底仓被削减后，在参考价位按实际成交均价回补；若当前底仓已全部消化，下一相邻网格批次自动顺位晋升为新的滚动底仓并重建参考价。

### 2. 三种库存化解模式对比

| 模式 | 目标底仓选择 | 打包比例与张数核算 | 执行顺序与边界 |
|---|---|---|---|
| **同向网格化解**（默认） | 本方向滚动底仓 | 按本侧当前活动层数 `N` 取 `50% ÷ N` 打包本侧滚动底仓，重算组合虚拟均价 | 达到四档移动止盈后，单腿平掉尾档与对应底仓份额 |
| **跨向对冲化解**（单币可选，默认关闭） | 比较同币种多空层数，取层数**唯一更深**一侧的滚动底仓（平局不跨向） | 按目标侧总层数 `N` 取 `50% ÷ N` 打包目标侧参考底仓；目标侧自身尾档仍保留同向化解 | 先 `reduce-only` 平掉盈利侧尾档，再削减目标侧底仓份额；运行中开关支持安全过渡收口 |
| **多币种协同化解**（策略组模式） | 全组所有运行/仅退出币种的多空双侧中，按最优可成交价取**实际浮亏层数最深**的一侧（平局稳定随机） | 份额 `50% ÷ N` 作用于盈利尾档入场名义价值，再按目标底仓固定参考价与合约乘数换算张数（不随市价漂移）；若目标最小 `1` 张名义价值 `>=` 盈利尾档，自动回退普通止盈 | 组合盈亏分母取盈利尾档入场名义价值（多取 bid、空取 ask）；达标后由盈利币种执行器依次提交两笔 `reduce-only` 市价 IOC，按目标批次从旧到新扣减 |

> 策略组中新加入的币种默认关闭底仓加倍（单边底仓名义价值 = `首单保证金 × 杠杆`），仅作用于新币种，不追溯既有运行币种。断线重连若本地补仓位已被大幅越价，系统会等待价格回穿后再触发，防止重连瞬间盲目追单。

---

## 行情热路径与性能门

在 `group_websocket` 模式下：
- 公共行情经有界 FIFO 逐 tick 进入内存阈值检查，仅保留最新非触发快照；私有订单/成交/仓位事件走独立有界无损 FIFO，任一队列满即触发策略组安全隔离；
- 跨币种组合盈亏使用预计算线性系数增量更新，未跨阈值时每组最多每 `100ms` 做一次数据库安全复核；真正发单前强制复验 **`200ms` 报价新鲜度**、配置版本、仓位版本与 Hub 单调序列，并先持久化幂等意图。

修改或部署行情热路径前，须通过 **2 倍速率真实行情回放性能门**（固定 60 秒 / `3,001` 条脱敏代表性行情，校验黄金文件触发一致性，任一热路径或候选端到端 `p99 > 100ms` 即返回非零退出码）：

```bash
PYTHONPATH=backend python -m app.cli.market_replay_benchmark \
  --capture backend/tests/fixtures/live_group_market_capture.ndjson \
  --speed 2 \
  --max-p99-ms 100
```

**实盘晋级门槛**：四币种影子/测试 Worker 连续 30 分钟平均 CPU `<= 25%`，零 `STREAM_STALE` / `STREAM_DISCONNECTED` / `STREAM_CALLBACK` 告警，私有队列深度 `<= 25%`，且本地账本与 Gate 持仓完全一致。

---

## 快速开始

### 1. 一键启动控制台（Docker Compose）

```bash
cp .env.example .env
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

将生成的密钥填入 `.env` 的 `APP_MASTER_KEY` 后启动：

```bash
docker compose up --build -d
```

打开 <http://127.0.0.1:8080> 完成首次管理员初始化。常用运维命令：

```bash
docker compose ps
docker compose logs -f
docker compose down
```

SQLite 数据库持久化在 Docker 命名卷 `gate_quant_data`，**请务必异地备份 `.env` 中的 `APP_MASTER_KEY`**（丢失后已加密的 Gate API 凭据无法解密）。

### 2. 启用实盘执行 Worker（显式五重硬约束）

默认 `EXECUTION_WORKER_ENABLED=false`。正式环境启用前须在 `.env` 显式配置全部安全边界（`legacy_polling` 配 `LIVE_STRATEGY_ID`；`group_shadow` / `group_websocket` 配 `LIVE_GROUP_ID`）：

```bash
EXECUTION_WORKER_ENABLED=true
EXECUTION_MODE=live
LIVE_TRADING_ACK=GATE_LIVE_REAL_FUNDS
LIVE_ALLOWED_CONTRACTS=BTC_USDT,ETH_USDT,SOL_USDT
LIVE_RUNTIME_MODE=group_websocket
LIVE_GROUP_ID=1
# 同时显式设置以下四项资金与风控硬上限：
# LIVE_MAX_LEVERAGE / LIVE_MAX_BASE_MARGIN_USDT / LIVE_MAX_ORDER_CONTRACTS / LIVE_MAX_STRATEGY_MARGIN_USDT

docker compose up --build -d api worker web
```

### 3. TestNet 链路冒烟测试

默认仅做只读 `GET` 预检，不输出余额、价格或凭据；触发最小张数下单验收需显式携带 `--execute --yes` 与四重上限参数（完整流程见 [docs/OPERATIONS.md](docs/OPERATIONS.md)）：

```bash
docker compose run --rm --no-deps api \
  python -m app.cli.testnet_smoke \
  --connection-id 1 \
  --strategy-id 1
```

---

## Gate API Key 权限要求

1. 使用 Gate APIv4 **主账户** Key（参考 [Gate APIv4 文档](https://www.gate.com/docs/developers/apiv4/en/) 与 [Account API](https://www.gate.com/docs/developers/apiv4/en/account/)）。
2. **只读连接**：仅开启永续合约（`futures`）只读权限，其余已启用权限均须为只读。
3. **交易连接**：开启永续合约读写权限，**禁止开启提现、钱包或现货写权限**，正式环境须绑定服务器固定 IP 白名单。
4. 正式环境与 TestNet Key 严格隔离；首次实盘前应先在 TestNet 与 `group_shadow` 影子模式下完成全链路验收。

---

## 本地开发与验证

后端（Python >= 3.10）：

```bash
cd backend
python3 -m pip install --user -e '.[dev]'
APP_MASTER_KEY='你的Fernet密钥' DATABASE_URL='sqlite:///./dev.db' uvicorn app.main:app --reload
python3 -m pytest tests -q
```

前端（Vite 开发态自动将 `/api` 代理至 `127.0.0.1:8000`）：

```bash
cd frontend
npm ci
npm run dev
npm test -- --run
npm run build
```

---

## 运维与进阶文档

- [docs/OPERATIONS.md](docs/OPERATIONS.md) — SQLite WAL 在线备份与恢复演练脚本（本地 / Docker 命名卷）、数据库受保护迁移（当前 Alembic 版本 `20260825_19`）、旧条件单模式切 `group_websocket` 8 步标准流程、TestNet Smoke CLI 细则与 PushPlus 出站箱规范。

---

## 风险与适用边界

- 动态网格与多级库存化解机制用于优化震荡行情下的资金效率与回撤斜率，**不承诺盈利**，也无法消除极端单边趋势、价格跳空、流动性枯竭、资金费率持续逆向、交易所限频、网络中断或强平风险。
- 网页仓位预算用于约束名义规模，不等同于交易所实时维持保证金率或强平价核算。
- 条件触发后的市价 IOC 仅提高成交概率，不保证成交价；跨向或跨币种双腿减仓在交易所侧并非原子事务。系统通过意图预落库、逐笔成交对账、幂等分配、未知状态停写与重启恢复降低工程风险，但任何交易所未知终态仍需人工核对。正式运行前请务必使用独立资金子账、最小权限 API Key、固定 IP 白名单、保守硬上限及经验证的异地数据库备份。
