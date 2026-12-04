# A2A 1.0 Task 问答历史

在启用原生澄清的 A2A 1.0 应用中，`historyLength` 可读取原 Task 的
用户消息、待答问题、已接纳回复和已确认结果。问题与 `status.message`
使用同一消息 ID。回复使用原接纳命令 ID。Local 从授权 Run 读取，
Temporal 从授权 Workflow 查询，复用原问题日志和回复校验。
[接入](../../docs/http-events.md#read-a-native-a2a-tasks-question-and-reply-history) · [A2A 规范](https://a2a-protocol.org/latest/specification/#324-history-length-semantics)

按条数和响应字节大小返回最近的连续消息。历史查询不推进 Run，不读模型
内部消息或子 Run 的回复。拒绝的回复不进入历史。Task 列表可返回历史并
省略产物字段。流式首次 Task 响应支持历史，后续更新继续展示当前状态。
零或省略 `historyLength` 时沿用原默认，省略历史字段。

## 验证

- 两个 Local 中断窗口均重开原 SQLite 库验证。分别覆盖 Inbox 已固定
  但 Run 尚未接收回复，以及 Run 已接纳但 Inbox 回执丢失。原问题、
  接纳的原命令 ID、后续问题和答复顺序一致。迟到或冲突回复未进入历史。
- 校验正数最近消息、零长度、Task 列表、Scope 隔离及非 A2A 的 SDK
  原输入。长提示的首次测试发现，计算字节预算时漏计了原生
  `status.message` 的大小。将原生 Task 和协议封装计入预算后，
  历史过长时仍可读取当前状态。原失败日志已保留。
- 官方 Python SDK 1.4.0 通过回环 HTTP 验证回复后从 `GetTask` 取得
  四条原消息，重放同一回复时通过流式入口读取两条最近消息。
- 隔离构建 `0.1.0a8+nodesessiondiag.110` 的 SHA-256 为
  `3f9a36fa2b0b6e25da46a2094dbb2abb49039506cd9d9634d84ae097a9a1d675`。
  源码、wheel 和安装目录的 568 个 Python 模块逐字节一致。HTTP 与
  相关隔离回归 274 项通过，25 项环境跳过，2 项独立 starter 未入选。
- 同包在实际 scoped Temporal 上的 36 项通过。替换 Worker 后读取
  原问题与已接纳回复，重复消息保留原 Task，原 Run History 回放通过。
- 同包在采用公开部署接纳协议的本机 Temporal 服务通过 1 项组合测试。
  重新打开宿主和 Worker 后，用原 Task ID 回复。待原 Session 释放当前
  Turn 且 Registry 归还根 Run 额度后，从同一 Context 创建第二 Task，
  模型读到上一轮业务内容。列表返回两条独立 Task，各自拥有原历史。
  两个根 Run、Session 和 Registry History 均回放通过。
- 四份旧的公开部署 Run／Registry History 回放通过。四份原统一候选
  和上轮 .109 wheel 核对原哈希。各日志与诊断包位于工作树同级的
  `framework-a2a-task-history/`。

本轮本机服务均已停止。Ubuntu `remote-contracts` 保持独立验收。
