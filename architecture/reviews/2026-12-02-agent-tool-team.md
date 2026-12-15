# 主 Agent 调用专家

`AgentToolTeam` 通过一个主 Agent 子 Run 采纳模型的原生函数调用，把注册专家的
参数 Schema 作为声明。已采纳调用由原 Team 派发给独立专家子 Run。
主 Agent 按原调用 ID 收到专家的已确认结果，然后生成最终答复。
专家交接涉及的审批、预算、取消和恢复继续使用各自的原 Action、Scope 和回执。
[SDK 和 Profile 接入](../../docs/orchestration.md#让主-agent-调用专家)

`AgentToolModelProvider` 转换无状态文本函数协议与主 Agent 的决策记录。
TeamStrategy 从原完成证明重建调用和结果的对应关系，并在派发前校验整批
专家名字、参数、调用 ID 和预算步骤。直接 SDK 与声明式 Profile 采用相同组件。
[OpenAI Agents SDK 主 Agent 模式](https://openai.github.io/openai-agents-python/multi_agent/#core-sdk-patterns)

## 本机验收

- 在 Python 3.12、Temporal Server 1.32.0／SDK 1.37.0 和 PostgreSQL 16.16
  配置下，源码和隔离 wheel 各通过同组 135 项，零失败、零跳过。
  同一隔离包在 SDK 1.35.0 实际服务上通过专家恢复专项。
- 同一隔离包用 SDK 1.35.0 和 1.37.0 分别回放同一批 44 份旧 History，
  两次记录逐份核对事件数及 SHA-256。
- 本地专项覆盖主 Agent 消费两个并行专家的完整函数组、同一专家多次调用、
  未注册专家、参数或配额错误、重复调用 ID、远程 Schema 引用拒绝，以及
  Chat Completions 的原函数调用与结果载荷。
- SQLite 重开、实际 Temporal Worker 替换后，重复审批返回原回执，
  已采纳的第一批调用只请求模型一次，专家的依赖工具只实际执行一次。
  父 Team 和各专家及主 Agent 的原 History 均逐一回放。
- 保留入口尚不存在时的失败，以及首次 Profile 夹具未让专家提出待审批工具
  而直接返回业务结果的失败。修正夹具后专项通过。
- 诊断 wheel 为 `0.1.0a8+nodesessiondiag.37`，SHA-256
  `b765b11409f45611c460c1bdfa1a36bd4b8408d81f69a7d3d51bd99c70bc621d`。
  531 个产品文件在归一化诊断版本号后与源码及安装目录逐项匹配。
  普通 Temporal、Coding Worker 完整身份与纯 History 身份比对通过。
  原冻结四份制品的摘要校验通过。

本轮证据在 `dist/framework-agent-tools-verified/` 与
`dist/temporal-integration-20261126/framework-agent-tools-*/`。
真实供应商的函数选择质量、Ubuntu 和跨宿主生产验收仍开放。
