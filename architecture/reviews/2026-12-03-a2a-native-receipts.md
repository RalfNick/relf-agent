# A2A 1.0 托管委派与原提交回执

在 A2A 1.0 Agent Card 可选声明 `urn:relf:a2a:message-receipts:v2`。
客户端显式选用后，`get_by_message` 发送 `relf/GetTaskByMessage`，
并核对响应中的原 Message ID。扩展只读取认证 Scope 的已提交 Inbox
信封、提交回执和原 Task。回复和控制记录不能作为提交回执。
[接入](../../docs/http-events.md#delegate-with-native-a2a-submission-receipts) · [A2A 扩展声明](https://a2a-protocol.org/latest/specification/#461-extension-declaration)

`A2AToolSource` 注册时校验对端接口和回执扩展。原工具效果键作为远端
消息 ID。父 Run 的原审批、未知效果和回执采纳契约继续生效。远端
仍在处理、回执缺失或结果未确认时，调用保留为待核验。已有 0.3
集成保留自己的固定回执路径。

## 验证

- Local 的实际父工具在审批前无远端提交。远端接纳并提交 Inbox 回执后
  丢弃 HTTP 响应，父 Run 进入待核验。重开两边的 SQLite 库后，确认
  父 Run 仅发送 1.0 的读操作，并采纳原 Task 完成结果。一条远端提交、
  一次模型调用。额外覆盖 Scope、错类型信封、无扩展声明、响应消息
  ID 不匹配和未完成 Inbox 的未知窗口。
- 本机真实回环 HTTP 验证原生工具调用和重连读取。相关隔离回归
  286 项通过，27 项按环境跳过，2 项独立 starter 未入选。既有官方
  A2A 客户端、独立官方服务和 0.3 回归均继续覆盖。选用同一安装包
  单独启动默认 HTTP starter，显式认证、冷重启和一条原 Run 保持通过。
- 同一安装包真实 PostgreSQL 16.16 有 12 项通过，覆盖丢失响应后
  通过另一连接读取原 Inbox、按 Scope 隔离及已有适配器契约。
- 首次 Temporal 交接夹具在模型 Activity 运行时关闭 Worker，原
  History 记录 `WorkerShutdown`。保留首轮 1 项失败和原 Run History。
  调整夹具为等待原持久审批停点再更换 Worker，验证读操作在批准前保持
  未决，批准后核验原 Task 与原结果。最终真实 Temporal 30 项通过，
  PostgreSQL 专项按环境跳过。原和新 Run History 均回放通过，公共部署
  Registry 只保留原准入及退休证据。
- 最终诊断包 `0.1.0a8+nodesessiondiag.112` 的 SHA-256 为
  `1b4c111639228bf3fe95e40676cef0301cd8ac46ee9404c078d1aa372a15520b`。
  源码、wheel 和安装目录的 570 个 Python 模块逐字节一致。与 .111
  相比，Python 字节差异涉及四个 A2A HTTP 模块。四份原统一候选和
  上一轮 .111 wheel 均核对原哈希。

验证包和日志保存在工作树同级的 `framework-a2a-native-receipts/`。
本轮临时 HTTP、PostgreSQL 和 Temporal 服务均已停止。
Ubuntu `remote-contracts` 及跨宿主生产组合继续独立验收。
