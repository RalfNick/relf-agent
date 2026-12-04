# RELF 内置 A2A 1.0 JSON-RPC 客户端

`A2AClient(protocol_version="1.0")` 在配置的端点固定使用原生 1.0。
原方法可提交、读取、取消及观察 Task，也可接续同一 Context、回答原
Task、查询有界历史及分页。1.0 响应使用既有 Python 字典形态表达
Task、Message 与事件。发现校验端点和版本。失去响应时，保留原请求
消息 ID 和选定协议。Task 回复和续接观察核对原 Task 与原 Context。

默认客户端继续使用 0.3。显式 RELF 回执和控制扩展沿原 0.3 路由，
受管理的 `A2AToolSource` 使用原固定收据协议。文本和数据 Part 的
JSON-RPC 互操作已有证据，Push、REST、gRPC、文件输出和生产跨宿主
继续单独验收。

[接入](../../docs/http-events.md#use-the-built-in-10-client) · [A2A 版本规范](https://a2a-protocol.org/latest/specification/#36-versioning)

## 验证

- 首轮回归确认旧包缺少版本参数，保留原失败日志。Local SQLite 重开
  后用同一 Task ID 读取问题及历史，原回复可重复提交。发现会接受并列的
  其他版本，但只采用配置端点的 1.0 接口。模拟原生拒绝时只发送一次请求。
- RELF 客户端与 RELF 服务经真实回环 HTTP 验证 SSE、断线续接、原
  Task 回复、取消、同 Context 新 Turn 和分页。RELF 客户端同时接入在
  独立解释器运行的官方 `a2a-sdk[http-server]==1.4.0` 服务，服务环境
  没有 RELF。该方向覆盖 Agent Card、直接 Message、Task SSE、标量数据
  Artifact 和列表。既有官方客户端访问 RELF 服务的用例继续通过。
- 最终诊断包 `0.1.0a8+nodesessiondiag.111` 的 SHA-256 为
  `68c4deedc0c966bb9b4d2e8186109029da931f9145e3cc9a297183cd69343b16`。
  源码、wheel 和安装目录的 569 个 Python 模块逐字节一致。与 .110
  相比，Python 字节差异仅涉及三个 A2A 客户端模块。
- 所选隔离回归 281 项通过，26 项按环境跳过，2 项独立 starter 未入选
  该轮。随后用同一安装包单独跑实际 HTTP starter，验证显式认证、
  冷重启、重复提交和一次 Run 接纳。真实 Temporal 的 29 项通过，覆盖原
  Task 问答、Scope、公开部署 Session、Worker 更换及 History 回放。
- 四份原统一候选和上一轮 .110 wheel 核对原哈希。诊断制品与日志
  保存在工作树同级的 `framework-a2a-native-client/`。本轮回环服务
  均已关闭，Ubuntu `remote-contracts` 继续独立验收。
