# Temporal 静态图检查点分支验收

## 执行与恢复

SDK 使用原 Scope 命令 Registry 预约稳定的新 Run 身份。同一命令在读取源检查点前查询已有分支回执。新分支固定源 Run、Release、节点和源执行实例，用专用 Workflow 类型启动。

新 Workflow 在采取后续业务动作前，通过受管理 Activity 重新读取原 Workflow 的只读检查点证据，并核对摘要。新 History 记录精确的原计划和已采纳节点值。分支沿用原父调度器，后续 Action 保持自己的身份、预算、审批和取消。源业务效果与原 Action 继续由源 Run 和原子 Run 持有。

专用 Workflow 类型需要能注册该类型的 Worker。节点采纳、审批和取消继续使用现有事件和控制协议。已结算的源图、相同的原 Release、1 MiB 的跨 Workflow 种子载荷上限适用于当前批次。

## 回归覆盖

- 原图运行中拒绝分支。源图成功后，从已采纳的并行节点启动独立 Run，完成节点没有再次调用模型。
- 跨 Worker 复用同一分支回执，重连读取原待审批操作。改变同一命令的预算会冲突，重复批准返回相同结果，状态合并按原依赖顺序进行。
- 取消另一个待审批分支后，源 Run 仍保持成功，审批工具的调用次数保持不变。
- 保存原图、已批准分支和已取消分支的三份原始 History。

## 主机故障记录

首轮源码和隔离并行回归分别出现 8 项失败、1 项错误，以及 9 项失败、18 项错误。失败窗口内宿主磁盘耗尽，日志记录了 SQLite 磁盘写入失败和 Temporal 分片状态不可用。第一次串行复验再次记录磁盘写入和临时目录创建失败。原日志及测试服务数据库分别保存在 `framework-temporal-graph-fork` 的 `source.log`、`isolated.log`、`source-retry.log` 和对应 SQLite 文件中。串行复验保留原用例和期限。

清理可重建的构建暂存后，第二次串行复验时磁盘仍为 100%。pytest 输出中断，最终退出码为 120。隔离阶段的记录保留在 `isolated-recovered.log`，磁盘观测保留在 `recovered-disk.log`。整组回归仍待稳定磁盘空间下复验。

## 已验证证据

- 本机 Temporal Service 1.32.0，源码和隔离 wheel 各通过三个检查点分支用例。源码使用 `temporalio==1.37.0`，隔离环境使用 `1.35.0`，均验证 Worker 重连、审批和取消。
- `temporalio==1.35.0` 与 `1.37.0` 分别成功回放了同一组 201 份 History，其中 198 份为原固定历史，另有本轮源图、成功分支和取消分支。逐份 SHA-256 已在回放前核验。
- 隔离 wheel 为 `0.1.0a8+nodesessiondiag.67`，SHA-256 为 `8882f795731efdf4f42f92cbc652cd4e70a9aafc0322355377c5cba2665ba1f0`。隔离导入和原统一候选四份制品的 SHA-256 已核对。

## 支持范围

覆盖 scoped Temporal 的独立静态图和 Local 同名 API。Temporal 公共部署接入、Coding composition、动态 DAG、Session Turn、原生会话历史、图像输入和补偿图需要独立的分支实现与验收。
