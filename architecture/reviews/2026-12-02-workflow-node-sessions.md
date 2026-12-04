# Temporal History Session 的受管理异步节点

`enable_workflow_node_sessions` 显式开启普通或部署准入 History Session 的
`GraphNode(executor=...)`。节点继续由原图的父 Run 受管理。独立静态图以及 Team、
动态 Workflow 中的嵌套图均使用正常的 Session 开启、提交和重新附接入口。

节点子 Run 保留原父身份、版本、输入和审批，只新增原 Coordinator 的观察标识及
空的会话历史字段。节点实际 handler 仍只读取图传入的 JSON 和配置。Coordinator
按原 Run 树核对完成证据，成功后发布输入和已采纳输出。部署准入 Session 还须等待
原根 Run 退休并释放额度。运行中的任务继续使用各自的原 Release。

## 验证范围

- 本机 Temporal CLI 1.9.1／Server 1.32.0，活体验证使用 temporalio 1.37.0。
  初次静态图探针覆盖普通和部署准入两种模式。正式回归覆盖独立静态图与 Team、
  动态 Workflow 中的嵌套图，每种均执行原审批重连、重复命令、批准去重和取消。
  采用分组核验后，两个原失败场景与只读校验用例的定向复验共 34 项通过。
- 同一修订 wheel 在本机独占测试服务上串行复验 **292 项通过**，无跳过，期限与并行轮相同。
- 部署场景额外核对审批期间根额度仍为一、完成发布后归零。两种模式都检查等待审批时
  Session 拒绝下一轮、下一轮接受的历史只包含上一轮输入与结果，以及取消后未增加
  业务写入。测试使用 SQLite 业务效果账本和独立的耐久回执夹具。
- 同一组 21 份实际 History 在 temporalio 1.35.0 和 1.37.0 上回放通过，涵盖
  普通与部署准入的静态图及 Team Session、原节点与取消 Run，以及上一版无会话部署的
  三份 History。逐份核对原 Coordinator、节点观察身份、历史投影和一次实际工具调用。
- 隔离安装装配文档 TOML，在普通、部署准入与默认配置之间检查发布与能力声明。
  wheel、阶段源码和隔离安装中 523 个包文件一致。
- 本地诊断 wheel 为 `0.1.0a8+nodesessiondiag.2`，SHA-256 为
  `15fd203b765cebbc7871940954f055f067ea08082dab0c99277e9fc4bf897a42`。
  制品、回放脚本与哈希在 `dist/framework-workflow-node-sessions-verification-final`，
  实际服务日志在 `dist/temporal-integration-20261126` 对应
  `framework-workflow-node-sessions-*` 目录。

首轮源码和首个隔离诊断 wheel 各有 258 项通过、2 项失败。保留
`framework-workflow-node-sessions-source`、`framework-workflow-node-sessions-installed`
及原 `nodesessiondiag.1` wheel。Team 与动态 Workflow 在取消原根后仍等待 Session
发布。Team 的 History 显示原根已退休，之后 Coordinator 的只读观察越过 10 秒
Activity 期限。新发布复用已有的分组读取，在组出口独立复核原 SDK 身份、原接纳
信封和回执。原根封存、Registry 退休、后代完成和 Activity／用例期限均保留。

采用分组核验后的并行整轮各为 291 通过、1 失败。静态图和 Team 均通过；动态部署
在源码侧达到业务成功后，等待 Session 状态超过期限。隔离 wheel 侧的审批已持久
接受，但节点 Tool Activity 在 handler 开始前超时。原业务账本为零。
`framework-workflow-node-sessions-source-final` 和
`framework-workflow-node-sessions-installed-final` 保留日志。两个服务的原 History 从已停止服务的本地数据库恢复，保留在动态场景的
`diagnostic-histories` 目录。与定向复验对照的超时事件已登记在
`dynamic-history-timeouts.json`。后续使用修订制品复验了同一并行场景。见[后续并行验收](2026-12-02-workflow-node-session-concurrency.md)。

外置 Session 数据、成员会话树、跨轮原生模型历史、Coding composition 和父流程
完成验证仍待独立支持。当前验收使用可信异步节点和本机 Temporal。
