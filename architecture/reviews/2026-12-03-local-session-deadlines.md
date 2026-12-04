# Local Session Turn 的业务期限

Local `AgentSession.submit()` 和 `AgentSession.run()` 接受 `deadline_at`。Session Authority 将原 UTC epoch 秒计入 `session_submit` 请求摘要，在同一事务内交给原 Run 接受。省略时间保持原命令格式。过去的合法截止时间仍可得到原 Turn 回执，由 Run 在派发前按 `deadline_exceeded` 处理。[用法](../../docs/session-api.md#set-a-business-deadline-for-a-turn)

Local Agent、顺序 Workflow、静态图、Team 和动态 DAG 共用期限机制。外置数据的写入回执和会话占用仍由原 Turn 结算。Session 发布校验使用原期限和容量发布规则重建 Turn Manifest，并继续比较原绑定。组合可保留会话身份，按每个 Turn 记录业务期限。`wait_timeout` 继续限制观察时间。

## 诊断记录

- `.85` 的回归日志记录 `AgentSession.submit()` 缺少 `deadline_at`。首次接通后，静态图、Team、动态 DAG 和远程会话绑定在恢复路径上将合法期限标记判为发布漂移。底层 `DefinitionMismatch` 与原始回归日志均保留。
- 发布校验现在复用独立 Run 的期限与容量规则，并保留图像和检查点标记的各自验证。修改后已覆盖带原容量限制的组合。测试夹具通过原 `approval_expiry_recorded` 事件读取审批期限。

## 验证

- 源码专项 14 项通过。覆盖无派发的过期 Turn、非法值不消耗命令、截止时间的幂等身份、宿主期限优先、关闭后冷恢复、晚批准及重复决定。实际调用尚未结束时，Session 仍然返回同一个忙碌 Run。
- 隔离安装回归使用 `-W error`，336 项通过，2 项需要 Temporal 服务的用例条件跳过。现有库兼容探针用 `.85` 启动并暂停图会话，用 `.86` 从同库取回原 Turn、原回执和问题，完成原下游操作一次。接着写入启用期限的新 Turn，使用原 Schema 15 门槛。
- 同一 `.86` wheel 的独立进程探针在人工停点后强制终止原进程。在原绝对时间过去后重新打开数据库，同一命令取回原回执，记录一次到期并取消，过期 Turn 无下游调用。该会话接受新 Turn 后，确认仅有一次新下游操作。
- `0.1.0a8+nodesessiondiag.86` wheel 的 SHA-256 为 `cecb689455d600971e8a2ec00b72ad1e3889418365b5ddc2b320742e4e0af74c`。553 个 Python 模块在源码、wheel 和隔离安装中逐字节一致，`relf --help` 通过。271 项既有 Coding Callable 指纹、`.85` wheel 和原统一候选四份制品校验通过。

Temporal 仍使用宿主配置的执行策略。调用方绝对时限、真实远程数据库组合及远端 CI 继续独立验收。
