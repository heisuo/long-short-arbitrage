# 简洁博客风格 UI

## 范围

按用户确认的方向，将 HedgeGrid 全站改为白底、浅灰边线、蓝色链接和浅色目录导航；保留自身品牌与原页面内容，不复制博客园品牌或资源。

- 14px 基础字号，数据表格 13px，辅助文字不低于 12px。
- 小圆角、紧凑间距，移除深色面板、渐变、大阴影。
- Rust 审计区使用白底分栏，追踪状态、峰值、回调价及技术详情内容均保留。
- 保留红色危险操作和异常提示、琥珀色警告、绿色正常状态及文字标签。
- 修复表格撑宽整页及隐藏开关输入框撑宽页面的问题，宽表格保留独立横向滚动；开关继续支持键盘操作。
- 只改公共 CSS 和浏览器主题色，不修改组件业务逻辑、API、交易参数、轮询频率或 Rust/Python 执行代码。

## 验证

本地浏览器使用纯合成数据，拦截全部 `/api/` 请求，只允许 GET；不读取真实账户，也不发送交易操作。

`frontend/scripts/check-layout.mjs` 覆盖 13 个页面、1440/1024/390/320px 四档宽度及登录页，检查全页溢出、表格字号、浅色导航、移动菜单、审计详情、策略组删除/平仓按钮原有可用性和焦点可见性，并输出桌面/手机截图。

```powershell
# 在 frontend 目录中；使用可用的本地 Node 与独立测试浏览器。
node node_modules/vite/bin/vite.js --host 127.0.0.1 --port 5175 --strictPort
# 另一终端：按环境指定依赖和浏览器路径，不使用用户浏览器会话。
$env:PLAYWRIGHT_MODULE = '<Playwright 安装目录>'
$env:CHROMIUM_EXECUTABLE = '<Chromium 或 Edge 可执行文件>'
$env:SCREENSHOT_DIR = '<截图输出目录>'
node scripts/check-layout.mjs
node node_modules/vitest/vitest.mjs run
node node_modules/typescript/bin/tsc -b
node node_modules/vite/bin/vite.js build
```

首次浏览器检查在旧样式上检出深色导航、表格小字，以及策略组/审计页面溢出；样式调整后通过。扩展检查也检出旧版编辑器及通知页隐藏开关 input 的定位溢出，改为相对容器内 1px 输入框后通过。

## 发布边界与回滚

仅更新 `web` 容器；使用本地已验证的 `frontend/dist`，保留旧哈希静态资源供已有浏览器会话加载。不会执行 `api`、`worker` 或 `market-engine` 的重建/重启命令。

- 旧网页镜像保留：`gate-quant-console-web:rollback-blog-style-20260905`。
- 新网页镜像：`gate-quant-console-web:blog-style-20260905`。
- 服务器源文件备份与发布证据：`/opt/gate-quant-console/.rollback/blog-style-20260905/`。
- 发布前后比对 API、worker、Rust 容器 ID、启动时间、重启次数及镜像；必须完全相同。
- 比对线上首页与本地构建文件，检查 readiness；数据库和账户配置不变。

必要时只将旧网页镜像重新标记为 `gate-quant-console-web:latest` 并执行 `docker compose up -d --no-deps --force-recreate web`；源文件从该目录的 `source-before.tgz` 恢复。不得回滚数据库或重启交易进程。

## 发布结果（2026-09-05）

- 41 项前端测试通过；TypeScript 检查及 Vite 生产构建通过。
- 13 页四档宽度、登录页、菜单、审计折叠区、按钮禁用保护与焦点对比度检查通过；桌面/手机截图已人工核对。
- 代码审查未发现阻断项；已将键盘焦点改成实色蓝框，浏览器验证原 1.56:1 对比度问题不再出现。
- 仅替换 web，镜像 `97ef59b1273f`，容器健康。
- 首页、CSS、JS 从公网返回 200；首页内容与构建产物完全一致。
- 样式 `index-BLEBc8ai.css` 本地/线上 SHA256 均为 `babd45059102b1bd5c3605e799bb86b43d828206e773065c69408fcd39f70b96`。
- API、worker、Rust 容器 ID、启动时间、重启次数和镜像前后完全一致；readiness 为 ready，数据库和加密检查正常。
