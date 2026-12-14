# Workflow 数值条件

静态图、动态 DAG 和有界循环共用 `BranchComparison`。左侧读取原任务
输入或已采纳结果，右侧可使用固定数值或合法的值引用。支持
`lt`、`lte`、`gt`、`gte` 和原有取反。类型判断限于有限 JSON 数字，
两侧引用均经过原依赖校验。原组合条件的声明顺序与短路行为保留。
[用法](../../docs/static-workflows.md#按数值阈值选择分支)

规则 Planner 可直接生成比较条件。模型 Planner 可显式启用
`comparison_conditions`，向模型声明比较方式和对应输出 Schema。默认
Planner、旧等值与组合条件以及默认循环策略沿用原序列化。执行权威仍使用
原声明、输入和已采纳结果推进 Workflow。

## 验证

- 修复前的两个定向用例因缺少数值条件入口而失败。最终源码组 19 项通过，
  包含静态图和动态 DAG 更换本机 Temporal Worker 后以原人工回复接续。
- Local SQLite 重开覆盖达到阈值与低于阈值。隔离安装另验证布尔值与数字
  字符串均在审批及派发前失败，两项通过。首次运行这两项时夹具误将空
  审批元组断言为列表，失败记录保留，产品未变。
- 隔离安装回归 342 项通过、零跳过，覆盖原图条件、动态 DAG、有界循环、
  节点恢复与实际 Temporal。临时 Temporal 服务均已停止。
- 十四份本次图和 DAG History，以及八份归档 History，按逐份匹配的内容
  摘要通过 temporalio 1.35.0 和 1.37.0 回放。
- 隔离包 `0.1.0a8+nodesessiondiag.119` 的 SHA-256 为
  `01f9f5560e6a6d555d7f02026167cabac442bc726c53e96550503a2614067350`。
  572 个 Python 模块在源码、wheel 和安装目录间逐字节一致。四份原统一候选
  的哈希已核对。

证据位于工作树同级的 `framework-numeric-workflow-conditions/`。
Ubuntu `remote-contracts`、真实模型规划质量和跨宿主生产继续独立验收。
