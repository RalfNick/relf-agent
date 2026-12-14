# Temporal scoped 复合 Run 的绝对期限

静态图、Team 与动态 DAG 通过原 Facade 接纳 `deadline_at`。父 Workflow 使用原编排 State 和调度循环。子 Run 的原请求固定有效绝对 UTC 秒、直接父 Run ID 和 Execution Epoch，沿原注册表和相同子命令取得回执。配有较短的根宿主期限时，后代继承较早的有效时间。[用法](../../docs/temporal-agent-api.md#set-an-absolute-business-deadline)

父子各自在原 History 中检查截止时间。子 Run 使用实际 Temporal 父身份复核请求。子调度只选择对应的 Workflow 类型，原 Executor、Action、审批和预算仍负责执行与结算。父 Run 到期后继续观察已启动后代，后代的实际执行及未知效果依旧保留原预算义务。

## 诊断与兼容

- `.89` 的失败用例确认此前拒绝 scoped 图的调用方截止时间。首次嵌套验证失败的四份 History 保留。定位到 Team 的输入是 `{task, results}`，验证夹具为零参数 Tool 显式映射成 `{}` 后通过。
- `.90` 保存为中间验证包。用 `.89` 回放 `.90` 的原继承期限叶子时，原类型虽已注册，旧请求验证无法接纳新父证据。最终 `.91` 把继承期限的叶子注册为 `ralf.temporal.deadline-child.v1`，新父编排使用 `ralf.temporal.deadline-parent.v1`。部署同一队列使用兼容 Worker，以保持新类型的调度和恢复。
- 保留原 Coding Callable 保护边界。通过 Worker／Replayer 的同一个机械路由扩展选择子类型，状态、Flow、Activity 控制及普通调用继续使用原实现。

## 本机验收

- `.91` 隔离安装回归在 `-W error` 下通过 196 项，28 项按服务条件跳过。
- 实机专项在 Temporal SDK 1.35.0 和 1.37.0 上各通过 7 项。覆盖静态图、Team、动态 DAG 过期零派发，嵌套 DAG 到叶子 Tool 的同一截止时间、Worker 更换、晚审批、在途处理器结束后的预算释放，以及后续图正常成功。嵌套用例逐份校验子 History 中的父 ID、Epoch 和期限。
- 两版 SDK 对同一批 133 份 History 逐份回放并校验 SHA-256，日志一致。其中 115 份来自原验收，18 份由本轮两版 SDK 生成。`.89` 对 `.91` 的父类型与继承期限的子类型均报告未注册。
- 同包原图工具及 A2A 本机验收通过 18 项，2 项依赖 Temporal 与 PostgreSQL 的组合条件跳过。本轮专用服务已关闭。
- `.91` wheel 的 SHA-256 为 `66223b501e522d33bbf7207cdd36719c765bfc3b6e60b9e6cdf16cf6ea2646b9`，556 个产品 Python 模块与隔离安装逐字节一致，CLI 帮助通过。271 项原 Coding Callable 指纹、`.89`、`.90` 和四份原统一制品校验通过。

本轮验收范围为普通 scoped Run。复合 Session 的后续验收另有[记录](2026-12-03-temporal-composite-session-deadlines.md)，公共部署和 Coding 继续使用现有宿主策略。
