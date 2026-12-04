# A2A 1.0 Task 澄清

启用 `enable_native_input_replies` 后，单一且由当前 Task 所有的待答问题
通过原生 `status.message` 与流式状态更新呈现。用户可以用 `taskId`
与一条文本或 JSON 对象回复。若同时提供 `contextId`，宿主核对原 Task 的
Context。多问题和子 Run 继续使用原显式目标，审批和效果核验使用原控制。
[接入说明](../../docs/http-events.md#answer-a-native-a2a-task-question)
· [A2A 交换示例](https://github.com/a2aproject/A2A/blob/main/docs/specification.md#63-multi-turn-interaction)

同一认证 Scope 内，Inbox 原子接纳消息 ID 与原问题 ID、目标摘要及规范化
请求摘要。SQLite 和 PostgreSQL 都可读取已接纳信封。回复被原 Run 或
Temporal Workflow 验证并接纳。重复消息找回原命令结果，同时读取当前
Task。Inbox 固定目标后，原 Run 在接收回复前或接收后中断，重新提交仍
使用原目标。历史任务定义、预算、回放和取消继续遵循原执行契约。

## 验证

- Local 覆盖入箱成功但原 Run 尚未接收回复，以及 Run 已接收但 Inbox
  回执丢失。这两个场景均重开 SQLite 后重试。第一条回复保留原处置，
  第二条问题保留待答，第二条新回复再完成原 Task。还覆盖结构化回复、
  Schema 拒绝、错误 Context、取消和后续 Session Turn 的 Context 推断。
- 官方 Python SDK 1.4.0 在独立环境中通过回环 HTTP 获取标准 SSE 问题，
  关闭观察流后只用 Task ID 回复。同一回复重试仍为同一个 Run。
- 首个隔离构建 `0.1.0a8+nodesessiondiag.108` 改动了 `ListTasks`
  复用的状态映射签名，HTTP 隔离回归有 9 项失败。最终包恢复原映射
  的调用方式，将问题投影保留在 Task 和流式状态转换处。首包、失败日志
  和原失败记录均已保留。
- 最终隔离包 `0.1.0a8+nodesessiondiag.109` 的 SHA-256 为
  `b24bb22efd6a29b1ff542262d182d3b4ff239038ac39e78bc727dd104b247379`。
  源码、wheel 和安装目录的 567 个 Python 模块逐字节一致。选定隔离回归
  272 项通过，25 项按环境跳过，2 项自建安装包的 starter 测试未入选。
- 同包在实际 scoped Temporal 上的 34 项通过，包括替换 Worker 后从同一
  Task 接纳回复、重复提交与新 History 回放。原执行契约的 Agent、Graph、
  Plan、Team、DAG、嵌套组合均覆盖停在问题和答复回执丢失两种窗口。
- PostgreSQL 16.16 的 11 项通过，覆盖独立连接的原信封读取、完成前后
  读取和 Scope 隔离。首次启动的 Unix 套接字路径超长，改用回环 TCP。
  第二次夹具因 SQL_ASCII 返回字节，重新用 UTF-8 初始化后通过。
- 四份原公开部署 Registry／Run History 用原 Workflow ID 和 namespace
  分别回放通过。探针首次将 Registry 文件名作为 Workflow ID，触发原
  SDK 地址校验。更正探针地址后通过，原 History 内容和哈希未变。
  四份原统一候选制品及上轮 .107 验证包核对原哈希。

日志和诊断包位于工作树同级的 `framework-a2a-native-input/`。本轮启动的
回环服务均已停止。
Task 的中间问答历史和公开部署 Session 组合仍待验收。
