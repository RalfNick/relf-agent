# 工具审批拒绝后的模型反馈

类型化交接的原对照用例中，RELF 在普通工具被拒绝后结束当前 Run，OpenAI Agents SDK 可把拒绝反馈交给模型。RELF 现在允许在普通模型工具上显式登记 `approval_rejection="model_feedback"`。默认拒绝行为沿用原契约，默认工具 Manifest 与前一诊断包逐字节一致。[原对照记录](../../docs/handoff-comparison.md)

拒绝命令仍由原 Local 事务或 Temporal Update 采纳。原 Action 保持 `failed`，附带已拒绝标记，且没有执行尝试、效果回执或工具额度消耗。固定反馈使用原工具调用 ID，进入同一模型交互的工具消息组。模型可消耗现有预算解释、停止或提出新的 Action。新 Action 遵循原审批及授权逻辑。无模型的直接工具节点和委托 Coding 的原生审批沿用既有路径。

## 验收

- 源码和隔离安装各 388 项定向离线回归通过。9 项依赖服务的测试在离线组跳过，随后在本机 Temporal Server 1.32.0／SDK 1.37.0 上各通过 9 项，保留警告即失败。覆盖 Local 冷恢复、Session 重开后跨 Turn 工具组配对、并行节点与直接工具节点，以及 Temporal 普通 Agent 和 Team 的跨 Worker 审批、重复拒绝回执、原 Action 无执行证据及 History 回放。
- 同一份源码探针生成的三条新 History 在隔离安装中由 SDK 1.35.0 和 1.37.0 分别回放通过。两条旧普通／部署 Session History 也在两个 SDK 版本回放通过。旧负向样本的队列冲突仍被拒绝。
- 隔离 wheel 为 `0.1.0a8+unified.20261201.1.approvalfeedbackdiag`，SHA-256 为 `24d08d28394b45f2960e5d703ae88ef820d40b6857dc33293344411903b5cf96`。515 个产品文件与源码逐字节一致，pip check、Ruff、格式和 Git 空白检查通过。两批冻结候选原包及四批对照夹具的哈希复核一致。
- 首轮本机服务因 Workflow 晚加载新模块触发警告门禁，测试进程触及 220 秒守护期限。把共享规则移到初始导入后，第二轮有一处 Team 结果断言采用了错误的外层成员包装。按既有 Team 返回契约修正夹具后，源码与隔离安装均通过原门槛。离线重跑另发现并发测试使用同一 pytest 临时目录时存在清理竞争，改用独立目录复验。相关日志保留。
- 模型回复由确定性夹具驱动。真实 Provider 对拒绝后的解释和替代方案质量、Ubuntu `remote-contracts` 仍待独立验收。

[工具配置及用法](../../docs/managed-tools.md#审批拒绝后的模型反馈)
