# Temporal scoped Run 的调用方绝对期限

Scoped Agent 和顺序 Workflow 可在原 Facade 提交时传入 `deadline_at`。调用方时间进入原 Scope 命令摘要，同一内容取回原回执。Temporal 使用所接纳 History 的确定性时钟。观察中断和业务到期各自沿原契约处理。[用法](../../docs/temporal-agent-api.md#set-an-absolute-business-deadline)

`ralf.temporal.deadline-run.v1` 是有绝对期限的原 Run 的版本化 Workflow 类型。沿用原注册表、Run ID、状态、Action、取消和恢复流程。接纳截止时间已经过去时，先记录原 Run 并在模型派发前到期。之后的派发、控制和 Activity 结果接纳也复核时间。调用方期限与宿主政策共同生效，实际在途调用和回执保留原结算语义。旧版 `.86` replay worker 对新 History 返回未注册类型，防止把它当成无期限 Workflow 执行。

## 诊断记录

- `.86` 的原实现拒绝 Facade 的 `deadline_at`。首次实际 Worker 验证在 SDK 1.37.0 严格警告下发现派生 Workflow 初始化时没有载入原 Workflow 的沙箱依赖，原 Task 失败已采集。同一沙箱正常执行原模块加载后通过，既有 Workflow 实现继续使用原加载方式。
- 第一轮隔离组合回归的上一批 Local A2A 夹具卡在退出，数据库显示业务已成功，进程采样确认持续处理 Future。已完成 Future 的 `gather` 可同步结束，使已挂起的完成回调无法获得调度。夹具明确让出事件循环后重跑，原日志与样本保留，产品安装包沿用同一 SHA。

## 实际计时、回放与安装

- 同一 wheel 的受影响隔离回归通过 125 项，6 项按服务条件跳过。重新运行用例时保持原期限。安装包也通过原 A2A 专项的 10 项本机验证，确认新 Worker 继续处理原类型。
- 使用同一 `.87` wheel 和本机 Temporal Server，SDK 1.35.0 和 1.37.0 的专项分别通过 12 项。覆盖 Agent／顺序 Workflow 过期后零派发、非法时间无命令占用、Worker 更换、重复原命令、晚审批拒绝、宿主期限更短和在途模型迟到后零工具调用。
- 两版 SDK 对同一份哈希清单的 95 份 History 逐份回放，结果一致。85 份是已有证据，10 份来自本轮两版 SDK 的实机验证。校验通过后关闭本轮专用服务。
- `0.1.0a8+nodesessiondiag.87` wheel SHA-256 为 `5debd8da7cf1ef55edc3d976072fca854b9c217f3e7c16bd3c4e7df3056e4fc0`。555 个 Python 模块在源码、wheel 和隔离安装中逐字节一致，CLI 帮助通过。271 项 Coding Callable 指纹、`.86` 原包及原统一制品校验通过。

复合 Workflow、Temporal Session、公共部署和 Coding 仍沿用原宿主策略。调用方绝对期限在这些组合下需要独立的父子传递、接纳和回放证据。
