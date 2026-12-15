# 外置 Session 树的受管理异步节点

配置 `enable_workflow_node_sessions` 时，可以同时选择外置 Session 树及其原保存协议。
SDK 使用原 `CompositeSessionTopology`，Profile 使用 `composite_sessions` 和
`session_writes`。采用部署准入时仍须显式选择原 Session 准入配置。

混合图中的 executor 只沿原父 Run 派发和结算。它携带原 Coordinator 观察标识，
以原请求、父执行 epoch 和原 Action 核对归属。Agent 成员继续携带原会话谱系并沿
各自的固定地址读写。executor 的请求中没有会话谱系、根数据快照或数据绑定字段。
原根 Run 仍负责保存聚合结果。Coordinator 使用原执行树确认后代安静、结果及
原保存已结算，部署准入额外等待原根退休。存储只负责原 CAS 与回执。

## 本地验收

- 普通混合静态图、普通 Team 中的嵌套混合图、以及部署准入型混合静态图，使用
  本机 Temporal 和 SQLite Session 数据。探针完成 Worker 重启后的原批准恢复、
  重复批准去重、两轮保存及第三轮取消。两次成功轮次使用同一私有成员地址，成员
  模型读取前一轮。取消轮次未新增根历史、成员历史或业务写入。
- 初始探针三项通过、部署场景在退出时失败。该场景已写出全部 History；失败发生在
  业务断言完成后的夹具清理。夹具原来先关闭 Session 执行 owner，再校验并关闭部署
  owner。复验调整为先完成原部署清理，再关闭 Session owner。原失败日志保存在
  `framework-workflow-node-external-session-probe`。
- 隔离安装从文档 TOML 组装普通和部署准入 Profile。523 个包文件与阶段源码及隔离
  安装一致，仓库源码与制品的包内容只相差诊断版本号。
- 首次扩展并行回归源码和隔离安装各 378 项通过、1 项失败。失败来自原 History-only
  Team 部署场景的取消，新增外置 Session 场景均通过。原始 History 显示嵌套图的
  Control Activity 在源码侧超时 5 次、隔离安装侧超时 4 次，取消轮没有写入。
  原包 `nodesessiondiag.4`、两组失败日志和逐份 History 保留。
- 后续复验将已有分组只读祖先验证用于只有一层原祖先的 Node Session Control
  Activity。原父子 epoch、会话接纳与根凭据仍须在退出时核验。未固定的关系
  回到原路径。增加了固定分支选择的回归，10 秒 Activity 与 45 秒观察期限保留。
  两边的 Team 取消专项复验均通过，相关七份 History 各无 Activity 超时，嵌套图
  Control Activity 的最大实测分别为 4.364 秒和 4.456 秒。
- 最终同组并行验收源码与隔离 wheel 各 **380 项通过**，无错误、失败或跳过。
  两边均完成原 History Session、外置 Session 与节点回归，且本机服务正常关闭。
- 同一组 **34 份 History** 在 temporalio 1.35.0 和 1.37.0 上均回放通过，包含
  新外置混合图、修复后的普通 Team 部署、旧 History-only 动态场景及既有外置会话树。
  首次核对脚本误将四个保存阶段视为一个 Activity，失败日志保留。修订脚本按
  inspect、session-write、verify、adopt 分别核对，沿用同一组 History 字节。
- 本地诊断包为 `0.1.0a8+nodesessiondiag.5`，SHA-256 为
  `304c320acc2f02d31a3d6791b6fb84c24964991cfc220abee9fcadd8f2ccafcf`。
  wheel 及回放日志位于 `dist/framework-workflow-node-external-session-verification-final`，
  本机服务日志位于 `dist/temporal-integration-20261126` 的相应批次目录。

跨轮原生模型历史、Coding 和包含 executor 图的父流程完成验证仍需独立支持。
外置存储的实际验收使用 SQLite 与本机 Temporal。
