# 自定义节点的父级完成验证

Team 或动态 Workflow 已可审核成员图的 executor 回执。父级冻结原图声明、成员路径、
子 Run、已结算 Action、输入、结果和效果键。Temporal 的直接节点回执使用节点的
原 Run 身份，Local 使用原图内的 Action。两端均接受同一条逻辑路径规则。

Temporal 只有在原节点结束、效果确认并且子 Run 结算后才采集证据。它复核声明的
executor 和父 Release、原子 Run 与 Action ID、效果键、参数及结果。纯 executor
回执的 `consumed_by` 为空，规则可显式选择是否要求模型消费。
父 Run 按原策略记录并采纳 verdict。拒绝的结果不进入 Session 发布。

## 验收

修复前的本地测试复现了提交时阻止节点组合的校验。源码探针 13 项通过，其中 5 项
使用本机 Temporal CLI 1.9.1／Server 1.32.0 和 temporalio 1.37.0，验证普通 Team、
普通动态 Workflow、History Session、外置 SQLite Session 及部署准入 History
Session。每项均在原审批等待处更换 Worker，重复批准只产生一次写入。SQLite
场景的拒绝结果未写入根 Session，原动作与回执保留。

使用 `0.1.0a8+nodesessiondiag.10` 诊断 wheel 复验。SHA-256 为
`303ef72704da2df77f7d25fcb5bd50bf2a470aaee24f28c17de378f011a52064`。
523 个包文件与阶段源码及隔离安装逐一核对，依赖检查通过。
源码与隔离 wheel 在独立本机服务并行各通过 210 项，包括新旧完成验证、旧 Worker
故障恢复及部署准入 SQLite 混合会话。两个服务均正常关闭。

同一 wheel 在 temporalio 1.35.0 和 1.37.0 上回放相同的 49 份 History。19 份
来自新增父级验证，包括原父 Run、成员图、executor、Session 和 Registry。其余
30 份来自此前的混合图和外置会话树。统一候选及首轮冻结目录的 8 份原制品通过
原 SHA-256 核对。

日志位于 `dist/temporal-integration-20261126/framework-workflow-node-completion-*`。
SDK 规则和配置见 [父级完成验证](../../docs/parent-completion.md#校验自定义节点回执)。
