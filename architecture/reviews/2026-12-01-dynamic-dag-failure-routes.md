# 动态 DAG 的显式失败分支

`DAGNode.on_failure_of` 沿静态计划 v6 复用 `$failure`、只读源限制和成功汇合规则。自定义 Planner 可声明该字段，`ModelDAGPlanner` 与 Profile 的 `dag-model` 需显式开启 `failure_routes`。未开启时模型输出 Schema 会拒绝该字段。动态 DAG 仍由原 Local／Temporal 父 Run 采纳计划、检查余额并派发注册成员。[配置与使用](../../docs/dynamic-dag.md#动态-dag-的失败分支)

CAS 修订保留已派发节点及其失败来源资格，允许替换待派发节点或最终输出绑定。模式切换发生在新的规划轮次。输出错误有两类证据，分别是子 Run 已确认失败，以及子 Run 已结算但结果未通过原节点输出 Schema。后一种情况在父 DAG 记录 `validation_error`，原子 Run 的成功回执仍可查询。父级仅将通过校验的结果采纳为该节点结果。未知模型结果保留在原核验流程。

## 验收

- 源码和隔离安装各 144 项通过，零跳过。包含模型选项开关、只读源预检、未知结果不启动备用节点、CAS 重复回执、已派发失败资格拒改、SQLite 重开、Temporal Worker 替换、原备用审批、取消和父级输出 Schema 拒绝。默认完成策略采用修订后的输出绑定。
- 隔离安装分别在 `temporalio` 1.35.0 和 1.37.0 回放同一 12 份新动态 DAG、6 份上一批静态失败分支及 3 份旧无状态 DAG History。原旧计划和默认模型 Planner／成功数门槛计划字节一致。
- 诊断 wheel 为 `0.1.0a8+unified.20261201.1.dagfallbackdiag`，SHA-256 为 `0a2ad8d67cb03a1e0204cec07a8d3ffc7984e56e472cc7c05247f6814d018736`。515 个产品文件与源码逐字节一致。安装后复验文档 Python 与 Profile 用例，pip check、Ruff、格式和 Git 空白检查通过。两批原候选和四组旧对照夹具的哈希一致。
- 保留未支持 `on_failure_of` 时的红色探针，以及父 DAG 输出 Schema 拒绝直接终止时的复现。规划模型由确定性夹具驱动，真实模型的分支选择质量、写补偿和 Ubuntu `remote-contracts` 仍待独立验证。
