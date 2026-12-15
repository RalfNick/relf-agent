# HTTP 事件流 Python 客户端验收

`A2AClient.subscribe_events()` 返回原 `EventEnvelope`，`stream_updates()` 使用现有
`AgentStreamEvent`。调用方指定认证所用 Scope，每个订阅使用一次 GET。传输关闭后使用
调用方已处理的最后游标重连。JSON-RPC 分页与 SSE 共用逐条记录校验。

- 离线测试覆盖分片 UTF-8、CRLF、非法 SSE ID、跨 Scope 或 Run、序号间隙、截断、响应字节限额、压缩响应和跨地址重定向。校验失败保留最后交付游标。
- 取消读取或显式关闭会等待当前读取停止，借用 HTTP 客户端由原持有者关闭。首轮清理失败回归发现 HTTPX 已设置响应关闭标记，第二次调用响应关闭时跳过了底层流。修复后保留原连接，重试实际清理。取消关闭等待后仍能取得原错误并再重试。
- 本机真实 HTTP 在模型执行中交付增量，SDK 关闭观察连接后原 Run 保持运行。续读的首尾与现有分页逐条相同，提交回执沿用原 Run。
- 本机 Temporal 经 ASGI 校验普通流、限额流，以及等待批准时强制退出 Worker 后的续读。远端和 Runtime SDK 的事件类型与内容相同，重复批准返回原回执。

最终源码和隔离 wheel 各通过 180 项相关回归且无跳过。在 SDK 1.35.0 和 1.37.0 上使用同一个隔离 wheel 回放相同的五份 History，包含 Worker 替换、原生流和声明式模型流。两次回放的文件散列一致。

本地诊断包版本为 `0.1.0a8+unified.20261201.1.a2astreamclientdiag.1`，SHA-256 为 `cc601bced3c71e8e13343b1663df7dadd31e0c8112317c9fa8506e7542aeae5b`。安装元数据、Python 与 CLI 版本一致。逐一核对 518 个 Python 文件，打包暂存树仅调整版本常量。

[SDK 用法](../../docs/http-events.md#consume-from-the-python-sdk)
