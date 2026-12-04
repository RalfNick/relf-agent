# 动态 DAG 的人工停点和计划修订

`GraphWorkflowSpec.from_node()` 将独立节点展开成原静态图声明，输出固定为该节点的值。同一声明可用于 DAG、Team 或独立 Workflow，继续通过原编译器、预算和受管理子 Run 执行。

`AgentRun.patch_plan()` 使用原 Scope、Release 和命令 ID，将类型化提案交给 Local 或 Temporal 已有的计划变更入口。已派发节点保持原声明，过期修订或试图修改已派发节点会被拒绝。成功的同一命令可在重连或终态后取回原回执。选择的是既有的执行和发布契约。

仓库分拣示例使用默认规则 Planner。收到人工问题后，将尚未派发的下游节点替换成已注册的分拣成员。真实执行验证原问题和所有者保持一致，重新打开 Runtime／Worker 后沿原控制提交答案，分拣只调用一次。

## 诊断记录

`.83` 的隔离安装缺少两个公共入口。先加入单节点构造后，Local 已可运行到原问题，仍缺少通过 `AgentRun` 修改计划的入口。两次失败记录分别保留为 `red.log` 和 `red-patch.log`。

## 隔离安装与恢复

- `relf_agent-0.1.0a8+nodesessiondiag.84-py3-none-any.whl` 的 SHA-256 为 `6832d2b7d3a73b4806c9b9b9920b12a60e1d587d9e021dec353aa70d8fa4cf2c`。552 个产品模块在源码、wheel 和安装环境中逐字节一致，`relf --help` 通过。先前 `.83` 和四份原统一制品的摘要全部一致。
- 隔离回归使用 `-W error`，220 项通过、25 项跳过。文档代码使用同一安装包在 SQLite 环境运行成功，结果为 `{"destination": "west"}`。
- 已用同一候选验证 Local SQLite 重开以及 SDK 1.37.0 的三个本机 Temporal 场景，覆盖普通 Run、History Session 和 Registry 4 Session。SDK 1.35.0 重跑普通 Run。四个 Temporal 场景覆盖 Worker 更换、原问题所有者、过期修订、非法修改、重复与冲突命令，以及正确的下游输出。会话结束后验证原占用或准入额度释放。
- 271 个 Coding Callable 指纹保持一致。远端 CI、其他部署组合及真实模型独立验收。
- 两版 SDK 对同一摘要清单的 81 份 History 回放逐条一致，其中 72 份为既有记录，9 份来自本轮的原父 Run、问题子 Run 和公共 Registry。
