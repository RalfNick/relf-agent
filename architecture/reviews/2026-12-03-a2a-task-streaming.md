# A2A 0.3.0 标准 Task 流

同一个 JSON-RPC POST 入口支持 `message/stream` 与 `tasks/resubscribe`。
宿主开启 `enable_task_streaming` 后，Agent Card 发布对应 streaming 能力。
提交沿用 `message/send` 的 Inbox 命令、Scope 和原执行引擎。
连接从当前 Task 开始，输出可观察的状态变更和已完成产物。原审批、澄清、
核验和终态结束当次观察。HTTP 断开停止观察，业务取消沿原 Task 控制进行。
[A2A 0.3.0 规范](https://a2a-protocol.org/v0.3.0/specification/)

SDK 验证请求、Task 与 context 身份，并共用原 HTTP 响应关闭及重试路径。
连接时间和响应字节沿用宿主边界。流在确认最终状态前结束时，客户端报告观察
未完成，可用原 Task ID 续接。完整耐久事件仍由已有游标接口读取。

## 验证证据

- 初始源码复现记录在 `red.log`。范围测试一度把外部 Scope 拒绝当成未知
  Task 的 JSON-RPC 错误，按现有 Scope 契约核对 HTTP 401 后通过。
  原输出保存在 `source-core.log`。
- 诊断 wheel 为 `0.1.0a8+nodesessiondiag.100`，SHA-256 为
  `54c51aff00ab53b75c8bc2818c3e3fd2dbd799ebf55fba4d941094bbc1cf3803`。
  源码、wheel 与安装目录的 558 个 Python 模块一致，原 Coding 盘点和
  上一轮 wheel／四份原统一候选制品哈希核对通过。
- 同包选定 A2A 回归 175 项通过、17 项按依赖或服务条件跳过。两项内部
  自建 wheel 的 starter 回归未在该选择中执行，另用固定 wheel 的
  `relf init` 生成 starter，验证两个顺序运行的 HTTP 实例、原 Task
  续接和重复消息只有一个 SQLite Run。
- 实际 Local HTTP 断连／重连用例通过。Temporal／PostgreSQL 实机用例
  在两个独立 HTTP 进程间恢复待审批 Task，完成原审批、一次业务写入、效果
  回执采纳、23 条原事件续读及根退休。原 History 回放通过。

验证日志位于工作树同级的 `framework-a2a-task-stream/`。集成证据使用本机
离线 Provider 和实际服务。此轮留待后续验收的独立 A2A 客户端已有
[专门记录](2026-12-03-a2a-official-interoperability.md)。Ubuntu
`remote-contracts` 继续独立验收。

[使用说明](../../docs/http-events.md#use-standard-a2a-task-streaming)
