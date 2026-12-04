# Workflow 节点输入 Schema

`GraphNode` 与 `DAGNode` 现在可声明 JSON Schema `input_schema`。
Local 与 Temporal 在选中节点后解析绑定并校验派发值。对 NodeExecutor，
检查的是业务输入，注册时的输入与配置 Schema 继续生效。条件跳过的
节点无需解析输入。自定义解释器和并行调度器的选择由原权威复核，
Local 编译器须保留原节点 ID 对应的显式 Schema。
[静态图用法](../../docs/static-workflows.md#校验节点绑定后的输入)

动态 DAG 的节点 Schema 固定在对应计划修订。待派发节点可以随修订
更新，已派发或结算的节点沿用原定义和回执。模型规划器可通过
`node_input_schemas` 显式启用提案字段，成员自身的约束继续生效。
[动态 DAG 用法](../../docs/dynamic-dag.md#validate-bound-node-input)

## 验收

- 源码和隔离 wheel 各通过同一组 213 项测试，零失败、零跳过。覆盖
  Agent、转换、Tool、NodeExecutor、串并行、动态 DAG、脚本模型提案、
  自定义组件验证和已派发修订保护。真实 Temporal 1.32.0／SDK 1.37.0
  覆盖普通图、普通动态 DAG 与部署准入图。非法节点未产生子预算，
  合法任务在 Worker 更换后沿用原审批，未重复调用规划模型。
- Temporal SDK 1.35.0 和 1.37.0 均在同一隔离 wheel 上回放 52 份
  相同的 History。其中本轮 12 份、此前 40 份，逐份核对事件数和 SHA-256。
- 源码与隔离 wheel 各通过 288 项指纹、部署准入与 Session 状态检查。
  普通 Temporal 发布身份保持。Coding 复合执行的 `next_calls` 指纹
  随校验更新。使用固定发布的已有任务仍由原发布匹配的 Worker 恢复。
- 本地独立进程以 `.25` 提交并停在审批，再以 `.26` 重开 SQLite，
  取得原 Run，重复审批返回同一回执，输出与旧输入一致。
- 隔离 wheel 为 `0.1.0a8+nodesessiondiag.26`，SHA-256 为
  `a7a0e41a3f648597904977293d81777f5f65c8944fc971058e0cd1e7a89334b8`。
  526 个产品文件与源码及安装文件逐项匹配，版本归一后与 `.25`
  比较只有本轮八个模块变化。CLI 版本与依赖检查通过，原统一候选四
  份 wheel／sdist 的 SHA-256 复核通过。

初始 11 项缺失能力复现及自定义编译器剥离约束的失败保留。原始结果在
`dist/framework-node-input-schema-final/` 和
`dist/temporal-integration-20261126/framework-node-input-schema-*`。
真实模型规划质量、跨宿主部署与 Ubuntu `remote-contracts` 继续独立验收。
