# 多节点有界循环的反馈绑定

在原 `BoundedLoopPolicy` 中，`initial` 从任务输入生成首轮的
`previous`，`carry` 从上一轮已采纳结果生成后续的 `previous`。
绑定可选择路径、默认值、对象或数组。策略在派发前校验并解析绑定，
固定下一轮输入。每轮仍是原 DAG 修订中的受管理调用，子 Workflow
可以包含多个节点。末轮完整结果继续用于停止判断和任务返回。
[使用指南](../../docs/bounded-loop-workflows.md#声明跨轮反馈)

## 验收

- 两节点循环先推进游标，再判断终止条件。首轮收到游标 2，第二轮
  收到 5，最终返回游标 8 和原核验详情。核验详情没有进入第二轮
  `previous`。Local 从 RuntimeProfile 装配策略，在第二轮审批时
  重开 SQLite。Temporal 在同一审批处更换 Worker，原 Action ID、
  摘要和重复审批回执一致。
- 源码和隔离安装的相邻回归各 **223 项通过、8 项按服务配置跳过**。
  接入本机 Temporal 后，源码与安装都通过同一组 **25 项**，
  安装包另通过 **2 项**旧循环的实际 Worker 进程更换及 History 回放。
  初次缺少新参数的 5 项回归失败保留在 `red.log`。
- LangGraph 1.2.24 使用两个节点与条件回边，RELF 使用两轮 DAG
  和多节点循环体。两边都在第二轮审批处重开 SQLite，按同一顺序
  消费输入并得到游标 8。实验使用本机离线任务。
  [LangGraph 图执行](https://docs.langchain.com/oss/python/langgraph/graph-api#graphs)
- 默认策略的发布身份和前两轮提案在 .130 与 .131 的实际安装环境中
  逐字节一致。指南的 Python 配置块从隔离安装环境执行通过。
- 同一批 **21 份 History** 在 temporalio 1.35.0 和 1.37.0 上通过回放。
  两组的事件数和 SHA-256 逐份一致，包含本批的父循环、原审批子 Run
  和此前保留的 19 份编排 History。两轮临时服务均已关闭。
- 隔离诊断 wheel `0.1.0a8+nodesessiondiag.131` 的 SHA-256 为
  `ef75fbb61ca89580155551717f5fd5b25dd086ac95a922910302d0207b59185f`。
  源码、wheel 与安装目录核对了 579 个产品文件。两组原统一候选和
  .130 原 wheel 通过其原摘要校验。

本批报告、History 和诊断包位于 `dist/framework-loop-feedback/`。
跨宿主运行、Ubuntu 门禁与真实模型任务质量继续独立验收。
