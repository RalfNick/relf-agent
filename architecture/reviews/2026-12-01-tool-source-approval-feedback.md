# 工具源审批反馈与类型化替代交接

`ToolPolicy` 接受与 `ToolSpec` 相同的 `approval_rejection`。Local 和 Temporal 的 `http-json`、`cli-json`、`mcp-http` Profile 在分配和发现之前校验策略。自定义 ToolSource 通过同一宿主策略注册。审批反馈随原工具 Manifest 固定。省略配置时，验收样本的默认工具 Manifest 与上一诊断包逐字节一致。[配置说明](../../docs/managed-tools.md#审批拒绝后的模型反馈)

类型化 Team 的验收场景中，入口 Agent 将工单编号交给账务 Agent，账务 Agent 等待原 HTTP 工具审批。替换 Temporal Worker 后拒绝原 Action，账务 Agent 收到未执行反馈，再按声明的路由和接收方 Schema 将工单编号及拒绝原因交给复核 Agent。复核成员返回待人工复核结果，两个接收成员的实际模型输入均没有入口私有备注。原 HTTP 调用零次，原 Action 无尝试、无业务回执，重复拒绝复用原审批回执。验收使用确定性模型。

## 验收

- 源码和隔离安装各 130 项通过、1 项跳过，覆盖实际回环 HTTP／MCP、CLI 配置、Local SQLite 重开、Temporal Server 1.32.0／SDK 1.37.0 Worker 替换。跳过项为已有的工具包 PostgreSQL EffectJournal 组合。保留警告即失败。
- 使用隔离安装将同一两份新 History（根 Team、账务 Agent）及两份旧 History（普通与部署 Session）分别在 SDK 1.35.0 和 1.37.0 下回放通过，旧队列冲突样本仍拒绝。两批冻结制品和四组既有对照夹具哈希复核通过。
- 诊断 wheel 版本为 `0.1.0a8+unified.20261201.1.sourceapprovaldiag`，SHA-256 为 `70565868671463fe6b67259cc9ab4fab257d551a2d675bbb45df74b4021504b5`。515 个产品文件与现有源码逐字节一致，pip check、Ruff、格式和 Git 空白检查通过。
- 实现前的预检探针复现三种 Profile 均拒绝字段。测试装配首轮的工具声明读取层级和 Assembly 关闭用法错误已修正。原结果保留。真实模型对替代交接的决策质量和 Ubuntu `remote-contracts` 仍待验证。
