# Workflow 名单条件

静态图、动态 DAG 和有界循环可以用 `BranchMembership` 检查完整 JSON 值
是否包含在数组中。名单可以写入定义，或通过原输入与已采纳的依赖结果取得。
两侧引用仍受原依赖和历史约束。JSON 类型保持精确，字符串和对象作为名单时
在派发前拒绝。
[使用指南](../../docs/static-workflows.md#按名单选择分支)

规则 Planner 可以直接声明该条件。模型 Planner 可通过
`membership_conditions` 将它加入计划提示及输出 Schema。原等值、数值、
组合条件和 Planner 的身份已与 .119 核对，序列化结果逐字节相同。

## 验证

- 新接口前的两项定向用例因缺少名单条件入口失败。源码复验 32 项通过，
  覆盖 SQLite 重开后继续命中或未命中、无效名单拒绝派发，以及静态图、
  动态 DAG 更换 Temporal Worker 后使用原人工回复。
- 隔离安装编排回归 355 项通过、零跳过，覆盖原条件、循环、节点恢复和
  实际 Temporal。临时服务均已关闭。
- 21 份本轮 Workflow History 和 14 份归档 History 使用同一测试安装包，
  在 temporalio 1.35.0 和 1.37.0 上逐份回放。两组文件的事件数和 SHA-256
  分别匹配。
- .120 诊断 wheel 的 SHA-256 为
  `1722f5f6d9d7a1ab24cd8cabf401cfbabf6a401f1e78d0d64c4fd38213d90766`。
  572 个 Python 模块在源码、wheel 和隔离安装间逐字节一致。四份原统一
  候选包的哈希已核对。

## 名单路由对照

用同一批本地 fixture 检查命中、未命中、整个对象匹配以及区分布尔值
与数字。每个用例在人工输入待处理时结束第一个进程，再在新进程恢复原运行库。
RELF 使用 `BranchMembership` 和原 Run 引用。LangGraph 1.2.24 使用
应用层等值路由函数、`interrupt` 和 SQLite Checkpointer 3.1.3。
两端各通过四项，十六个进程步骤均验证了原待答或最终路由。
[LangGraph 条件边](https://docs.langchain.com/oss/python/langgraph/graph-api#conditional-edges) · [LangGraph 中断](https://docs.langchain.com/oss/python/langgraph/interrupts)

首次对照夹具给 RELF 的提交与回答用了同一命令 ID，原冲突拒绝已保留。
改用独立命令 ID 后完成对照，产品包未变。此组对照仅验证确定性的本地条件
与跨进程恢复。

原始日志、诊断包和对照脚本在工作树同级的 `framework-workflow-membership/`。
Ubuntu `remote-contracts`、跨宿主生产和真实模型规划质量继续独立验收。
