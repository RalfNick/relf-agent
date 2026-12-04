# 已采纳 DAG 的拓扑预览与版本对比

Local CLI 从原 SQLite 数据库读取已采纳的动态 DAG，可同时读取目标和参考
版本。通过原 Scope 校验后，两个版本使用同一 Run 快照。SDK 的
`preview_plan_revision()` 接受原 Local 或 Temporal 的版本视图，按节点 ID
比较声明摘要与依赖，并单独报告提案摘要是否变化。JSON、文本及 Mermaid
沿用声明预览格式。能力建设对应持久化工作流的观察和调试入口。
[使用指南](../../docs/dynamic-dag.md#查看已采纳的计划版本) · [LangGraph 持久化](https://docs.langchain.com/oss/python/langgraph/persistence)

## 验收

- Local 在已派发的审批节点等待期间修订待派发尾节点。关闭宿主后从独立
  CLI 进程读取原版和最新版。报告显示新增 `new_tail`、移除
  `old_tail`。Mermaid 标记目标图上的新增节点。重连时事件序列及
  待审批动作仍是原记录，批准后记录工具执行一次。
- 回归覆盖同一节点声明变化、只改变整体提案摘要、未采纳计划、过期版本
  及跨 Scope 拒绝。报告保留版本号、依赖与摘要，过滤原任务与绑定值。
- 源码与隔离安装的相关回归各 **165 项通过、6 项按服务配置跳过**。
  实际本机 Temporal 两轮各 **20 项通过**。更换 Worker 后从原 History
  读取补丁前后版本，使用同一 SDK 函数生成报告。两轮临时服务均已关闭。
- 相同 **22 份 History** 在 temporalio 1.35.0 和 1.37.0 上全部回放。
  逐份事件数、SHA-256 一致。包括本次修改前后拓扑的父 Workflow 与前批
  保留的 21 份编排 History。
- 诊断 wheel `0.1.0a8+nodesessiondiag.133` 的 SHA-256 为
  `bbd43c0262f69240b4d4bddfa28310889f411231811c29a83d4a41e12cf63807`。
  核对源码、wheel 及独立安装中的 580 个产品文件。两组原统一候选和
  .132 wheel 通过各自原摘要校验。初次缺少公共入口和图中变更标记的
  失败日志已保留。

报告、History 和诊断包位于 `dist/framework-adopted-workflow-preview/`。
跨宿主、Ubuntu 门禁与真实模型效果继续独立验收。
