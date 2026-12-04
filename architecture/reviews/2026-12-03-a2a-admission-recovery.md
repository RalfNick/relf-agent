# A2A 1.0 从原执行权威恢复接纳回执

当 Inbox 已接纳文本／数据 Message、回执尚未完成时，
`relf/GetTaskByMessage` 可用同一 Scope、命令 ID、原请求及选定定义和预算，
验证原 Run 或 Session Turn 的持久接纳。Local 使用原事务命令回执。
scoped Temporal 使用原 Workflow 与 Session Coordinator 查询。公开部署使用
原 Registry 和 Workflow／Coordinator 证据。观察过程不调用提交、启动、
批准、驱动或补写 Inbox。
[接入](../../docs/http-events.md#delegate-with-native-a2a-submission-receipts)

只有 Inbox 信封、原请求冲突、原 Task 不可观察时，父 Action 保持待核验。
已接纳但未完成业务的 Task 仍返回原状态。图片的 Inbox 只保存请求摘要，
本批继续使用已完成 Inbox 回执。scoped Session 的读查询使用更新的 Worker。
本机测试使用原有独立公开或公开 Session 发布契约。

## 验证

- Local 冷重启覆盖首个 Session Turn 和同 Context 的下一 Turn。查到的
  Task ID 与故障注入点观察的原接纳回执一致。额外覆盖只有 Inbox
  信封、预算变化、无权限 Scope、回复信封和重复读取。
- 实际父 Agent 的审批工具在 Inbox 回执完成前与完成后两个响应丢失
  窗口均通过。父与远端重开 SQLite 后只读取原 Message，远端执行
  一次，父 Run 采纳原结果。两条同包定向测试通过。
- 首轮源码及冻结 .113 暴露了公开提交的 JSON 表示回归。恢复原 Tuple
  到 JSON Array 规范化。随后夹具发现公开 Session 发布要求 Coordinator
  来源，已分别选用支持独立和 Session 的公开发布。首次 .114 组中夹具
  主动调用的公开 `drive` 返回 `definition_mismatch`，记录保留。
  按本批回执验收使用原 Run 的自然推进和只读状态观察。
- 最终包 `0.1.0a8+nodesessiondiag.114` 的 SHA-256 为
  `9c206bdf8d51ff5e4626dc83c7366a38688ecf1bb9fb6c21a2bb271a24c04184`。
  源码、wheel 和安装目录的 570 个 Python 模块逐字节一致。隔离回归
  377 项通过，27 项按环境跳过，2 项独立 starter 未入选。
- 同包实际 Temporal 组 34 项通过、1 项 PostgreSQL 专项按环境跳过。
  两种 Temporal 模式的独立 Run、首 Turn 与下一 Turn均恢复原 ID。
  Run、Session 及公共 Registry History 均回放通过。另对四份以前封存的
  公开 Run／Registry History 独立回放并通过。
- 同包实际 PostgreSQL 16.16 组 13 项通过，包括通过另一连接读取仍缺
  Inbox 完成回执的 A2A 原任务。原 .112、.113 与四份统一候选核对哈希。

证据与诊断包位于工作树同级的 `framework-a2a-admission-recovery/`。
本轮临时服务均已关闭。Ubuntu `remote-contracts` 与跨宿主生产仍独立验收。
