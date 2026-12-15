# HTTP Run 事件流验收

在现有 `A2AApplication` 和 `LocalA2AService` 可选启用 `enable_run_event_stream`。原 Agent Card 仍通过 JSON-RPC 提供标准 A2A 轮询子集。RELF SSE 扩展借用现有事件订阅、授权与 Scope 绑定，以同一耐久事件和游标提供远端观察。

- 真实本机 HTTP 夹具在模型未结束时交付增量。关闭连接后，原 Run 仍在执行。用 `Last-Event-ID` 重连后的 SSE 与 JSON-RPC 分页拼出同一组连续记录，复用原提交回执。
- 本机 Temporal 实际运行成功和限额两种场景。经 ASGI 续读的记录逐条匹配原 History 投影。重复审批返回相同回执，原工具各执行一次。
- 验证默认关闭、非法参数、外部 Scope 或 Run 游标拒绝、单连接响应大小和超大事件。断开模拟连接会等待在途异步读取结束；观察超时不会驱动或取消原 Run。审计只记录脱敏身份引用。
- 首次扩大回归保留 141 项通过和 1 项失败。旧测试将借用语义绑定到包装器没有 `aclose()`。回归改为直接验证包装器可幂等关闭且底层借用 Provider 不被关闭。

源码和隔离安装在本机 Temporal Server 1.32.0、SDK 1.37.0 各通过同组 143 项测试且无跳过。隔离 wheel 各用 SDK 1.35.0 和 1.37.0 回放相同的四份 History，包含两份 HTTP 续读来源和两份声明式模型增量来源，文件散列相同。

本地诊断包版本为 `0.1.0a8+unified.20261201.1.httpeventstreamdiag.1`，SHA-256 为 `41a5de55c8ba7c58cd5610ccba08b13d279c538c5e50660741520028cdc540da`。安装元数据、Python 及 CLI 版本一致。517 个 Python 文件与源码对应，打包暂存树仅替换版本常量。生产代理与负载矩阵、Ubuntu `remote-contracts` 及真实模型质量沿独立验收记录。

[HTTP 配置及续读方法](../../docs/http-events.md#follow-a-run-with-server-sent-events)
