# 动态 DAG 中绑定原写入的补偿

`DAGNode.compensates` 与静态计划复用 `$effect`。只读失败来源通过 `on_failure_of`
声明。原写入和补偿均使用已登记的单写入 Workflow 成员。提案采纳时检查两端实际
效果类别，补偿成员还需开启审批。模型 Planner 的 `compensation=True` 和
Profile 中的同名开关决定模型能否在提案中使用该字段。[用法](../../docs/dynamic-dag.md#动态-dag-的写入补偿)

Local 读取已结算成员中的原 Tool Action。Temporal 从已结算 Graph 子 Run 的
权威观测中检查原 Native 写入子 Run、Scope、父子身份与 Release。补偿参数携带
动态节点 ID 和实际写入 Run／Action ID、效果键与原结果。已派发的写入来源资格
通过 CAS 固定，已派发的补偿继续使用原提交内容和审批。

实测路径复用合成订单账本。原预留正常确认时，动态 DAG 到达补偿审批。修改输出
绑定并替换 Worker 后，能取回原修订回执和补偿审批。模拟预留入账后丢失响应时，
先修订输出并替换 Worker，再用账本核验原预留 Action。结算后出现补偿审批。
两条路径各写入一次预留与一次释放，重复审批复用原回执。

## 验收

- 源码和隔离安装各 145 项通过、零跳过。验收使用本机 Temporal 1.32.0、SDK 1.37.0 和 PostgreSQL 16.16。两个服务在每轮结束后退出。
- 14 份新动态补偿 History 和 8 份原静态补偿 History 在 SDK 1.35.0、1.37.0 上按相同文件回放通过。默认 Planner、原失败路由及静态补偿计划字节一致。
- 隔离包通过文档编译、Profile 校验，以及 Local 直接 Tool、无批准配置拒绝、原写入响应丢失后重开和核验探针。两个候选和四组既有对照夹具的哈希一致。
- 诊断包为 `0.1.0a8+unified.20261201.1.dagcompdiag`，SHA-256 为 `dc927f8e6fb696d3bd90a461ccd0501cbc14444bf10eb7c8a96dedc436728b59`。516 个产品文件逐字节一致。pip check、Ruff、格式及 Git 空白检查通过。
- 源码整组门禁期间 Temporal 开发服务曾记录一次 `SendHeader called multiple times`。测试、History 回放和服务退出均通过。保留该输出和最初缺少声明字段的红色探针。模型使用确定性夹具，真实模型规划质量与 Ubuntu `remote-contracts` 仍待验收。
