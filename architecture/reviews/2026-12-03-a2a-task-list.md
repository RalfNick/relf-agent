# A2A 1.0 任务列表

`ListTasks` 在显式启用的 Local 服务上读取 SQLite 中原 Scope 可见的根
Run。SQLite 在保存原 Run 修订时同时保存更新时间。读取使用 Scope、
更新时间和 Run ID 的索引，按严格小于上一页边界的键续读。状态、上下文、
时间和作用域在客户端获得数据前由原权威过滤。页内任务和总数在同一 SQLite
读取快照中获取。原审批和命令、Inbox 回执及执行状态仍由各自组件持有。
[A2A 规范](https://github.com/a2aproject/A2A/blob/main/docs/specification.md#314-list-tasks)

## 验证

- 初始红测记录缺少列表入口。首次独立 SDK 探针使用了错误的 Enum 导出，改用
  官方 `TaskState` 后通过。两次输出保存在 `red.log` 和 `source-native.log`。
- 官方 Python SDK 1.4.0 核对三项原 Task 的两页结果、终页 token、总数、
  状态时间戳和可选产物。源级 5 项验证还覆盖双 Scope 同库隔离、跨 Engine
  重开使用原游标、按更新时间重排、条件变更拒绝和响应字节截断续读。
- `EXPLAIN QUERY PLAN` 显示总数查询按 Scope 使用原根 Run 索引，列表查询在
  同一索引上使用时间边界。父子测试确认只有根 Run 进入列表。历史记录按原
  终态或接纳时间回退，缺少可靠时间的记录按 Run ID 排序且不输出时间戳。
- 隔离包 `0.1.0a8+nodesessiondiag.103` 的 SHA-256 为
  `2772660ba702643a5fbd44b4f73153c7ac0971a136454242319c035cb9bd683e`。
  安装目录、wheel 和源码的 562 个 Python 模块逐字节一致。选定回归
  202 项通过、19 项按环境跳过，2 项自行构建 starter 测试未入选。
- 原 .102 安装包提交并完成任务，.103 在同库列出原产物并接纳新任务。
  .102 随后重新打开数据库成功读取两项原 Inbox 回执。旧包和四份原统一
  候选制品保持原哈希。
- 同一 .103 安装包通过 A2A 0.3 和 1.0 的两项 Temporal／PostgreSQL
  双宿主回归。两项均复核一次业务写入和原 Run／Registry History 回放，
  此次测试启动的服务均已停止。

日志、查询计划和验证 wheel 位于工作树同级的 `framework-a2a-list/`。
后续 [Temporal 列表验收](2026-12-03-temporal-task-list.md) 有独立记录。
一般多轮续接、消息历史和 Ubuntu
`remote-contracts` 继续单独交付或验收。

[接入与分页语义](../../docs/http-events.md#list-native-a2a-tasks)
