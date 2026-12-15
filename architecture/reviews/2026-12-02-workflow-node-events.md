# 可续读的 Workflow 节点事件

LangGraph 的 `tasks` 模式提供工作节点的开始与结束事件。RELF 从现有事件读取明确的节点调度、结果采纳、已确认失败路由和跳过。应用可在审批停点存下原游标，重连以后从同一位置继续。[LangGraph 节点流](https://docs.langchain.com/oss/python/langgraph/streaming#tasks) · [RELF 使用](../../docs/agent-stream-updates.md#读取静态图和动态-dag-的节点事件)

## 实现和边界

- Local 静态图的节点 ID 已在原生命周期事件内。SDK 直接投影这些记录。Local 动态 DAG 在原调度、观察和跳过的事务事件内保留节点、子调用和计划修订。
- Temporal 在原始子调用意图与结果观察事件附加节点变化。只有图采纳结果后才显示完成。经过原核验允许恢复的失败分支显示失败，原始子 Run 及动作证据继续可追查。选择新的 History patch 时发布该信息，旧 History 保留原事件内容与顺序。五组已存前代指纹用于回放，当前 Worker 注册使用准确指纹。
- SDK 沿用原 Run 或运行树的序号。节点视图只补结构化元数据。应用处理一个事件的全部变化后保存一次游标。批准、回复和取消沿原权威操作，完整终止原因由原 Run 与子 Run 记录提供。

## 验收范围

先用旧 SDK 复现缺少统一节点事件字段，再覆盖 Local SQLite 重开、Temporal Worker 更换、重复审批、原始子调用身份和游标前缀与后缀逐项一致。包括 Team 内静态备用图、根动态 DAG、Team 内动态 DAG 及 Team 内静态成功数门槛。也核对条件跳过、旧 Local 记录投影及不合法的重复节点元数据。

## 结果

- 源码和隔离 wheel 的同组回归均为 345 项通过、2 项 PostgreSQL 条件跳过。按 JUnit 测试标识和状态逐项比对一致。两端另各通过一项真实 Temporal 节点跳过测试，核对跳过分支未登记子调用和成功分支只运行一次。本机 Temporal Server 1.32.0 已关闭。
- Temporal SDK 1.35.0 和 1.37.0 均用隔离 wheel 回放同一批 166 份 History，含 158 份既有记录和 8 份新根及工具子 Run History。每份文件校验 SHA-256，两版回放日志一致。
- 确认 535 个 Python 模块匹配当前源码和诊断版本。最终 wheel `0.1.0a8+nodesessiondiag.55` 的 SHA-256 为 `90e8fc12023827a975e9a64706523a390e41fb5f61dd094beaa9692b9ddc3a0d`。格式调整前构建的诊断 wheel 和失败日志已保留。CLI、依赖、Ruff、格式、Git 空白及原统一候选四份制品的 SHA-256 检查通过。
