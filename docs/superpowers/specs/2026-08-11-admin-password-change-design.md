# 管理员密码修改功能设计

## 目标

为已初始化的 HedgeGrid 控制台增加“安全设置”页面。已登录管理员输入当前密码、新密码和确认密码后，可以更新管理员密码；更新成功立即撤销该管理员的全部会话并返回登录页。量化 Worker、Gate 连接、策略运行和持仓不受影响。

## 方案选择

采用独立的已认证修改密码接口，而不是服务器命令行重置或修改后保留当前会话：

- 推荐方案：`POST /api/auth/change-password`，校验当前密码，更新 Argon2 哈希，删除全部会话，清除当前 Cookie，前端回到登录页。该方案满足主动改密与失窃会话失效两项要求。
- 不采用“修改后保留当前会话”：体验少一步，但无法证明当前浏览器会话仍由知道新密码的人控制。
- 不采用“仅服务器重置”：可用于灾难恢复，但没有网页入口，也无法验证当前密码。

## 后端设计

新增请求模型 `PasswordChangeRequest`：

- `current_password`：12–256 字符。
- `new_password`：12–256 字符。

新增认证服务函数 `change_admin_password(session, user_id, current_password, new_password)`。它在同一数据库事务中完成：

1. 按当前会话的 `user_id` 读取管理员。
2. 使用现有 Argon2 校验当前密码；失败不修改任何记录。
3. 为新密码生成新的 Argon2 哈希。
4. 删除该管理员的全部 `UserSession`。
5. 提交事务。

新增 `POST /api/auth/change-password`：必须通过现有 Session Cookie 和 CSRF 校验。当前密码错误返回统一的 `401 当前密码错误`；成功返回 `204` 并删除浏览器 Session Cookie。接口和日志不得返回、记录或持久化明文密码。

## 前端设计

新增 `/security` 路由和“安全设置”导航项。页面包含：

- 当前密码，使用 `autocomplete="current-password"`。
- 新密码，使用 `autocomplete="new-password"`。
- 确认新密码。
- 明确说明成功后所有设备需要重新登录，但策略 Worker 不停止。

前端先检查新密码至少 12 位以及两次输入一致；提交时携带当前 CSRF Token。成功后清空 AuthProvider 中的认证状态和 CSRF Token，由现有应用认证门自动显示登录页。失败时只显示后端安全错误信息，三个密码字段始终以 password 类型显示且不会写入 URL、日志或本地存储。

## 安全与并发

- 使用已有 Argon2 参数和 HttpOnly、SameSite=strict Cookie。
- 密码更新与全会话删除必须原子提交，不能出现密码已变但旧会话仍有效的中间状态。
- 被其他设备撤销的会话在下一次 API 请求时得到 401。
- 密码修改只访问 `users` 与 `sessions` 表，不重启 API 之外的 Worker，不修改策略数据库记录，不调用 Gate API。

## 测试与验收

后端测试覆盖：CSRF 必需、当前密码错误无副作用、成功后旧密码失效、新密码可登录、当前与其他会话全部撤销、Cookie 删除、长度边界校验。

前端测试覆盖：导航和页面可达、字段类型与 autocomplete、确认密码不一致时不请求、成功请求携带 CSRF 且跳回登录页、后端错误可见。最后运行后端全量测试、前端全量测试和生产构建；部署后验证网页可访问、改密接口存在，并确认实盘 Worker 容器 ID、重启次数、心跳、Gate 双边仓位均未改变。
