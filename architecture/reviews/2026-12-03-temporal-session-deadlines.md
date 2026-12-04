# Temporal scoped Session Turn 的绝对业务期限

普通 History Session 的原生 Agent 和顺序 Workflow 接受 `deadline_at`。Coordinator 通过已注册 `submit_deadline` Update 接纳原 Turn 和启动意图，截止时间随原命令摘要进入 History。同一个子 Run 复用 `ralf.temporal.deadline-run.v1`，校验实际 Coordinator 父关系并按原确定性时钟计时。[用法](../../docs/temporal-sessions.md#为-turn-设置绝对业务期限)

过期的 Run 按原取消和证据契约结算。Coordinator 只在原 Run 报告已静默、无未结算效果或预留额度时释放 Session。已有的普通 Turn 路由和 `session_submit` 回执格式继续可用。迟到输出及过期输入不会进入成功对话历史。

## 诊断与兼容

- `.87` 隔离包的失败用例记录 Session 客户端缺少 `deadline_at`。第一版 `.88` 保留用于对照。`.89` 增加 Worker SDK 注册资格验证，在进入接纳前拒绝不支持 Worker 插件的 Coordinator。
- `.87` 对 `.89` 的同一份新 Coordinator History 在已接纳的 `submit_deadline` Update 处报告非确定性。初探原错误及按原 Update 事件编号验证的结果已保留。启用绝对期限 Turn 后，原队列应持续运行支持该能力的 Coordinator 和子 Run Worker。
- 调用方重复使用同一截止时间可取回原 Turn 和原拒绝回执。改变或省略时间会产生幂等冲突。非法时间、将截止时间放入旧提交 Update 或放入 Session 绑定均被拒绝。

## 本机验收

- 同一 `.89` wheel 的隔离回归使用 `-W error`，228 项通过，17 项根据实际服务配置跳过。
- 同包在 Temporal SDK 1.35.0 和 1.37.0 各通过 13 项专项。实机覆盖 Agent／顺序过期零派发、Worker 更换、原审批与回执重放、在途模型结束前保持 Session 占用，以及后续成功 Turn 只读取已采纳的对话。结构化用例验证图像输入和时间随同一命令固定。
- 两版 SDK 对同一哈希清单的 115 份 History 逐份回放，日志一致。95 份来自已有验收，20 份来自本轮的 Coordinator 和子 Run。
- 普通 Session 服务与独立 Run 期限同包复验共 17 项通过。30 秒的诊断采样保留，原容量恢复用例在原门槛内完成。`.87` 对照同一耗时用例也通过，并在 40 秒采样时仍在运行。本轮专用 Temporal 已关闭。
- `0.1.0a8+nodesessiondiag.89` wheel 的 SHA-256 为 `81eb87ebd071b8132f9caccc5cfae9a6bd40f8414030a0d9993bde7f54eadce4`。555 个 Python 模块在源码、wheel 和隔离安装中逐字节一致，CLI 帮助通过。271 项原 Coding Callable 指纹、`.87`、`.88` 以及四份原统一制品通过校验。

图、Team、动态 DAG、公共部署和 Coding Session 继续使用宿主配置的执行策略。完整调用方期限需要这些组合各自的父子传播、接纳和回放证据。
