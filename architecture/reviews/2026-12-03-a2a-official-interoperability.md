# A2A 0.3 JSON-RPC 客户端互操作

官方 Python SDK 0.3.26 与 1.4.0 各自在独立环境中安装，通过发现 Agent Card
接入真实回环 HTTP 服务。1.4.0 经 SDK 的 0.3 兼容传输访问。客户端进程
无法导入 RELF，服务使用独立安装的 wheel。
[A2A 0.3.0 规范](https://a2a-protocol.org/v0.3.0/specification/) ·
[SDK 0.3.26](https://pypi.org/project/a2a-sdk/0.3.26/) ·
[SDK 1.4.0](https://pypi.org/project/a2a-sdk/1.4.0/)

## 复现和修复

- 原诊断包 `0.1.0a8+nodesessiondiag.100` 上，4 项互操作用例中
  1 项通过、3 项失败。0.3.26 可续接原 Task，但它将以 JSON 返回的未知
  Task 错误解析为 SSE 格式失败。1.4.0 兼容客户端默认在流式提交中发送
  `blocking: true`，服务以轮询规则拒绝提交。
- 已启用的 `message/stream` 接受可选的布尔 `blocking`。流式请求仍沿
  原参数摘要、Inbox 和执行权威接纳。轮询入口继续拒绝 `blocking: true`。
- 已认证的流式请求在打开观察前也通过 SSE 返回有界 JSON-RPC 错误帧。
  请求 ID 连同错误码返回。认证失败仍使用现有 HTTP 401。

## 隔离安装

- 诊断 wheel 为 `0.1.0a8+nodesessiondiag.101`，SHA-256 为
  `c41fbffa96dcae42eeb64c56fd099bca6fce91d023a38f91f640e0935d824db9`。
  558 个 Python 模块的源码、wheel 与安装目录逐字节一致。原 .100 wheel
  与四份原统一候选制品的哈希核对通过。
- 同包选定 A2A 回归 180 项通过、17 项按配置跳过、2 项自建包 starter
  测试未入选。该组包含官方 SDK 的 4 项用例，覆盖发现、流式提交、关闭
  观察、续接、读取原产物、重复提交、未知 Task、暂未支持的历史长度和
  同消息 ID 的内容冲突。每个用例均核对只有一个 Inbox 回执和一个 Run。
- 同包通过实际 Temporal／PostgreSQL 重启回归。两个独立 HTTP 宿主续接
  原待审批 Task，采纳原效果回执和一次业务写入，续读原游标 23 条事件。
  根 Run 退休，Run／Registry History 均回放成功。测试拥有的服务已停止。

原失败 `baseline-100.log`、安装回归 `install-a2a.log`、两套客户端依赖
锁定和校验结果保存在工作树同级的 `framework-a2a-official-interop/`。
Ubuntu `remote-contracts` 的证据继续单独验收。

[使用说明](../../docs/http-events.md#use-standard-a2a-task-streaming)
