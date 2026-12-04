# A2A 多轮托管委派

`A2AContextToolSource` 和 Profile 的 `contextual = true` 显式启用多轮委派。
首轮返回原 Task 和 Context。下一轮把 Context ID 放入原审批参数，创建同一
Session 中的新 Task。每个父 Action 使用自己的稳定效果键作为远端 Message ID。
查询、轮询和恢复核对相应的 Context。父 Run 和远端 Session 沿各自原执行权威推进。
[接入](../../docs/http-events.md#continue-a-managed-a2a-conversation)

对端同时开启 A2A 1.0、Context 和原回执时，原生 Agent Card 发布相应能力。
托管工具在发现阶段验证这些能力。原无状态工具登记默认沿用三字段结果。

## 验证

- 修复前，配置入口拒绝 `contextual`。首次实现的测试又定位到原生 Agent Card
  转换只投影已选扩展。修正后，发现能够识别明确开启的两项能力。
- Local 父图在远端 Inbox 完成前、完成后分别丢失第二轮响应。双方冷重启后，
  原 Task 及 Context 可通过原 Message ID 恢复，且不补写缺失的 Inbox 回执。
  两轮共执行两次，第二轮保留首轮记忆。提交、轮询或核验返回其他 Context 时拒绝采纳。
- 实际回环 HTTP 验证了 Local 两轮及 Temporal 父 Agent 使用 PostgreSQL
  效果日志调用同一对端的两轮。隔离安装核心组 164 项通过、18 项按环境跳过。
  实际服务组 68 项通过、零跳过，含已安装的官方 A2A SDK 互操作回归。
- .117 与 .118 双向恢复原无状态委派，覆盖 Inbox 完成前后共四个场景。
  八份相同归档 History 通过 temporalio 1.35.0 和 1.37.0 回放。
- .118 诊断 wheel 的 SHA-256 为
  `82f10b6407295c657ea16ed8bc79c5f01da475df639b84e30c8d5be0299b31e4`。
  源码、wheel 和隔离安装的 572 个 Python 模块逐字节一致。四份原统一候选
  哈希已核对，原失败保留。

本机证据和诊断包位于工作树同级的 `framework-a2a-context-delegation/`。
临时服务已停止。Ubuntu `remote-contracts`、跨宿主生产与实际模型质量仍独立验收。
