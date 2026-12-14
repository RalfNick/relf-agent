# 静态图的失败备用路径

为静态图增加 `GraphNode.on_failure_of`，使业务可针对某个直接依赖的已确认失败声明备用节点。节点输入通过 `ValueRef("$failure")` 读取原节点 ID 和固定错误码。Local 沿原节点帧与 SQLite 事务记录失败，Temporal 沿原子 Run 观测和父 History 采纳。两个执行器复用既有调度和绑定校验。静态计划 v6 固定新声明，普通样本和成功数门槛样本的历史计划字节复核一致。[用法](../../docs/parallel-workflows.md#按已确认失败走备用节点) · [LangGraph 节点错误处理](https://docs.langchain.com/oss/python/langgraph/fault-tolerance#error-handling)

源节点必须声明只读工具。可处理错误沿用原成功数门槛的已确认失败分类。未知结果留在原核验流程，未派发备用节点。备用节点独立遵守授权、预算、审批和写入效果契约。所有匹配条件均未满足时，整图以失败结束。

## 验收

- 指定源码和隔离安装各 166 项通过，零跳过；保留警告即失败。包括主路径成功、原节点确认失败、条件不匹配、未知结果保留核验、写工具源拒绝和 SQLite 重开后批准备用节点的原 Action。
- 在 Temporal Server 1.32.0／SDK 1.37.0 上，经两组并发上限实际替换 Worker，原备用节点审批续接，重复命令返回原回执，主节点没有重跑。六条新 History 与两条旧 Session History 在同一隔离安装上分别通过 SDK 1.35.0 与 1.37.0 回放，旧冲突队列探针仍拒绝。
- 诊断 wheel 为 `0.1.0a8+unified.20261201.1.graphfallbackdiag`，SHA-256 为 `898e7037c922a8caa48f29a3ee9048f1a65c71389833bbfcf0bd53b018b1f5e6`。515 个产品文件与源码逐字节一致，文档用例在隔离包验证，pip check、Ruff、格式和 Git 空白检查通过。原候选包及四组对照夹具哈希一致。
- 实现前的选择器探针确认缺少 `on_failure_of`。首轮 Local 夹具遗漏必需的 `command_id`，补齐后复验，保留原日志。动态 DAG 失败路由、写入补偿和 Ubuntu `remote-contracts` 仍需各自验收。
