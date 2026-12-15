# 静态图与动态 DAG 的有序数组绑定

`InputList` 使用同一绑定编解码和解释规则组装节点输入或最终输出。数组保留
声明顺序、显式 null 和缺失默认值。数组内引用仍须满足依赖祖先规则，
补偿节点也仍须得到完整的原效果证据。有界数组与对象共享嵌套深度上限。
见[静态图指南](../../docs/static-workflows.md#按指定顺序组装数组)。

有界批量分发默认按原索引键返回对象。可在 JSON／TOML Profile 中选择
`result_format = "array"`，也可注册 `ListFanOutDAGPlanner`。原 Planner
负责验证请求及生成节点和依赖。数组 Planner 将原提案的收集绑定改为
数组，由原 Local 或 Temporal 权威采纳和执行。汇总成员沿原预算、审批
和 Action 契约接收已采纳的结果。[批量指南](../../docs/fan-out-workflows.md#收集为有序数组)

## 验收

- 源码与目录外隔离 wheel 的 222 个离线用例结果逐项一致。各 217 通过、
  5 个服务条件跳过。覆盖声明与编解码、补偿依赖、逆序完成、默认与数组
  汇总、JSON／TOML 工厂、SQLite 原审批重开、共享状态和原节点回归。
- 同一源码和准确隔离 wheel 各通过 4 项真实本机 Temporal 验收。验证静态
  图停在审批后重启 Worker、找到原回执并重复审批；还验证默认对象批量、
  对象批量审批后 Worker 进程替换，以及数组汇总的同类恢复。两轮服务
  均正常关闭。
- 两轮真实服务共保存 64 份 History。使用 temporalio 1.35.0 和 1.37.0
  分别回放同一批原始文件，全部通过，并逐份核对事件数与 SHA-256。
- 原默认普通 Release、默认批量 Release、Coding 组合和其 History 指纹
  与上一诊断 wheel 逐字节一致。上一 wheel 的绑定解码显式拒绝新语法；
  含数组绑定的任务需要使用支持该语法的 SDK 和 Worker。
- 诊断 wheel 为 `0.1.0a8+nodesessiondiag.15`，SHA-256 为
  `00ae921c578d4a2e84b24873d3dc453b2269d838428bf8de04a1e6213b2e1262`。
  525 个包文件逐项一致，隔离依赖检查通过。两组冻结目录各 4 份原制品均
  通过原 SHA-256 核对。

首轮 Temporal 为 3 通过、1 失败。静态图夹具使用了错误的
`asubmit` 名称。改用公开 `submit` 和终态等待契约后，两端同组均通过。
首次独立回放的收集也保留了由 pytest 当前目录符号链接造成的重复计数记录。
原始日志位于工作区 `dist/temporal-integration-20261126/` 下的
`framework-array-workflow-bindings-source*` 与
`framework-array-workflow-bindings-installed`。隔离安装、回放及兼容记录在
`dist/framework-array-workflow-bindings-final/`。

本轮验收限于有序绑定及所选审批恢复场景。默认模型规划 Schema、持续流式
工作流、现场模型质量、Ubuntu remote-contracts 和公开发行仍分别验收。
