# PushPlus Notifications Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 增加全局 PushPlus 加密配置、持久告警出站箱、独立发送调度和网页设置，使交易组件只负责落库告警，任何推送故障都不改变交易状态。

**Architecture:** SQLite 中只保存一行全局配置及不可丢失的出站事件；Token 使用现有 `SecretBox` 加密，API 永不返回明文。后端生命周期启动一个有界调度器，从出站箱领取事件并通过可替换的 PushPlus 客户端发送；交易代码只调用同步入队接口，不等待网络。先完成通知子系统，worker 离线监控和交易事件接线留到 worker 计划。

**Tech Stack:** FastAPI、SQLAlchemy 2、Alembic、httpx、Pydantic、React 19、TypeScript、Vitest、pytest。

---

### Task 1: 持久化配置与出站箱

**Files:**
- Modify: `backend/app/models.py`
- Create: `backend/alembic/versions/20260809_09_pushplus_notifications.py`
- Modify: `backend/app/core/schema_compat.py`
- Modify: `backend/tests/test_execution_migrations.py`
- Create: `backend/tests/test_notification_models.py`

- [x] **Step 1: 写失败测试**

测试空库迁移和从 `20260808_08` 升级后存在 `notification_settings`、`notification_outbox`；验证唯一全局配置、枚举、1～60 分钟静默窗口、最多三次尝试、去重键和 UTC 时间约束。

- [x] **Step 2: 验证 RED**

Run: `pytest -q backend/tests/test_notification_models.py backend/tests/test_execution_migrations.py`

Expected: 新模型或新 revision 不存在而失败。

- [x] **Step 3: 最小实现**

增加 `NotificationSetting` 与 `NotificationOutbox` ORM；迁移创建表和待处理/去重索引；为 `20260809_09` 注册冻结 schema validator。配置默认关闭，四类开关默认开启，静默时间默认 5 分钟，Token 可空。

- [x] **Step 4: 验证 GREEN**

Run: `pytest -q backend/tests/test_notification_models.py backend/tests/test_execution_migrations.py`

- [x] **Step 5: 提交**

`git commit -m "Persist PushPlus notification state"`

### Task 2: 配置仓储与安全 API

**Files:**
- Create: `backend/app/schemas/notifications.py`
- Create: `backend/app/services/notifications.py`
- Create: `backend/app/api/notifications.py`
- Modify: `backend/app/main.py`
- Create: `backend/tests/test_notifications_api.py`

- [x] **Step 1: 写失败测试**

覆盖首次保存、Token 加密和尾部掩码、读取不回显、留空保留、显式替换、无 Token 时禁止启用、四类开关、静默时间边界、CSRF、审计内容不含 Token。

- [x] **Step 2: 验证 RED**

Run: `pytest -q backend/tests/test_notifications_api.py`

- [x] **Step 3: 最小实现**

实现 `GET/PATCH /api/notifications/settings`。PATCH 中空 Token 表示保留；新 Token 经长度和字符集校验后加密。响应只含 `configured`、掩码、开关、静默时间、版本及最近发送元数据。

- [x] **Step 4: 验证 GREEN**

Run: `pytest -q backend/tests/test_notifications_api.py backend/tests/test_auth_api.py`

- [x] **Step 5: 提交**

`git commit -m "Add secure PushPlus settings API"`

### Task 3: 去重出站箱与 PushPlus 客户端

**Files:**
- Modify: `backend/app/services/notifications.py`
- Create: `backend/app/services/pushplus_client.py`
- Create: `backend/tests/test_notification_outbox.py`
- Create: `backend/tests/test_pushplus_client.py`

- [x] **Step 1: 写失败测试**

覆盖四类开关、`strategy_id+side+event_code` 去重、静默期累计、优先级、纯文本脱敏模板、HTTPS 请求体、`code=200` 仅记 accepted、超时/429/5xx/业务拒绝、递增退避、第三次后 failed，且异常不含 Token 或完整上游响应。

- [x] **Step 2: 验证 RED**

Run: `pytest -q backend/tests/test_notification_outbox.py backend/tests/test_pushplus_client.py`

- [x] **Step 3: 最小实现**

实现同步 `enqueue_notification` 和异步 `PushPlusClient.send`。发送器只接收解密后的局部 Token 与已脱敏消息；结果对象只保留业务码、消息流水号和安全错误码。

- [x] **Step 4: 验证 GREEN**

Run: `pytest -q backend/tests/test_notification_outbox.py backend/tests/test_pushplus_client.py`

- [x] **Step 5: 提交**

`git commit -m "Add durable PushPlus outbox"`

### Task 4: 独立调度与测试推送

**Files:**
- Create: `backend/app/services/notification_dispatcher.py`
- Modify: `backend/app/api/notifications.py`
- Modify: `backend/app/main.py`
- Modify: `backend/tests/test_notifications_api.py`
- Create: `backend/tests/test_notification_dispatcher.py`

- [x] **Step 1: 写失败测试**

覆盖原子领取、单事件发送、发送期间不持有数据库事务、成功 accepted、失败重排、配置热加载、关闭后跳过普通事件、并发调度不重复，以及 `POST /api/notifications/test` 仅入队不直接等待外网。

- [x] **Step 2: 验证 RED**

Run: `pytest -q backend/tests/test_notification_dispatcher.py backend/tests/test_notifications_api.py`

- [x] **Step 3: 最小实现**

实现单进程异步调度循环和显式 `dispatch_once` 测试边界；FastAPI lifespan 启动/停止任务。测试推送生成 service 类高优先级事件，返回 queued，不宣称 APP 已送达。

- [x] **Step 4: 验证 GREEN**

Run: `pytest -q backend/tests/test_notification_dispatcher.py backend/tests/test_notifications_api.py backend/tests/test_system_api.py`

- [x] **Step 5: 提交**

`git commit -m "Dispatch PushPlus notifications safely"`

### Task 5: 网页推送设置

**Files:**
- Modify: `frontend/src/api/client.ts`
- Create: `frontend/src/pages/NotificationSettingsPage.tsx`
- Create: `frontend/src/pages/notification-settings.test.tsx`
- Modify: `frontend/src/App.tsx`
- Modify: `frontend/src/components/AppShell.tsx`
- Modify: `frontend/src/styles/global.css`

- [x] **Step 1: 写失败测试**

覆盖读取掩码、Token 密码框、留空保留、四类开关、1～60 分钟、先保存后测试、成功仅显示“已入队/已受理”而非“已送达”，页面 DOM 不出现 Token。

- [x] **Step 2: 验证 RED**

Run: `cd frontend && npm test -- --run src/pages/notification-settings.test.tsx`

- [x] **Step 3: 最小实现**

增加 `/notifications` 路由、侧边栏入口和响应式表单；测试按钮在存在未保存 Token 时先 PATCH 再 POST test。

- [x] **Step 4: 验证 GREEN**

Run: `cd frontend && npm test -- --run && npm run build`

- [x] **Step 5: 提交**

`git commit -m "Add PushPlus settings page"`

### Task 6: 阶段验收

**Files:**
- Modify: `README.md`
- Modify: `.env.example`

- [x] **Step 1: 文档化**

说明 Token 加密、出站箱语义、accepted 不等于送达、三次重试和 PushPlus 故障不阻塞交易。明确 worker 离线检测与真实交易事件接线仍由下一计划完成。

审查加固同时覆盖：请求校验错误凭据脱敏、不可变发送记录与静默期后续累计、10,000 条活跃队列容量、显式可淘汰事件及本地丢弃计数、以网络完成时间计算重试、运行期间僵死领取恢复，以及独立 PushPlus 超时配置。

- [x] **Step 2: 全量验证**

Run: `pytest -q backend/tests`

Run: `cd frontend && npm test -- --run && npm run build`

Run: `python3 -m compileall -q backend/app && git diff --check`

- [x] **Step 3: 敏感扫描**

扫描独立 32/64 位十六进制值及长凭据赋值；允许的测试值只能是明显 fixture。确认 API、日志、测试快照和文档均无真实 Token。

- [x] **Step 4: 提交**

`git commit -m "Document PushPlus notification subsystem"`
