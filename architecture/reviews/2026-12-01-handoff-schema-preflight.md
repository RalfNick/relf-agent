# 内置 Team 交接 Schema 的提交预检

接收方声明形状合法但引用不存在时，原 Team 策略只在实际交接时解析该引用。复现中，Local 将带有这类声明的根 Run 排入队列，Temporal 的新提交校验也接受该声明。若入口成员有工具，在配置问题暴露前，它可以按原策略执行已获授权的操作。

此次在新根提交解析引用。覆盖 Local 及 Temporal 的无会话根提交，包括嵌套的内置 `HandoffTeam`。引用使用现有离线 Schema 注册表，支持同文档的 `$defs`、嵌入资源和锚点。无有效引用时的错误包含接收方别名。实际业务输入仍在相应成员派发前按接收方 Schema 校验。

原 Local 回执去重先于预检。普通 Temporal 在原 Run 回执查找之后预检，部署入口对首次提交预检。普通 Temporal 可能已登记命令 ID，修正后使用新命令 ID。Temporal Session 绑定沿原路径。旧 Run／History 的校验和选人策略源码保持原有行为，旧 Release 的策略身份已用安装包比对。

## 证据

- 先写五项回归并复现四个 Local 用例及一个 Temporal 部署新提交校验失败。补充引用指向非 Schema 和正向嵌入资源用例。
- 源码和隔离安装的同组离线回归各 110 通过，9 项因未配置真实服务跳过。隔离安装首轮误用上层仓库的 pytest `pythonpath`，保留离线 52 项失败和服务组 4 项失败。修正测试根配置后复验。
- 单独复现原 Temporal 单测时钟夹具在旧源码中缺少 `workflow.time_ns`，只补固定模拟时钟。原断言保持。
- 冻结诊断 wheel 为 `0.1.0a8+unified.20261201.1.handoffpreflightdiag`，SHA-256 为 `3f5cca45f908400e5a081d41e17ee886e830df692015a6df01852cf5f6a5e671`。旧诊断源码创建原 Run 后，新安装包用同一命令拿到原回执，独立新命令拒绝相同错误配置。安装前后的 Temporal 策略身份与实现摘要一致。
- 本机 Temporal Server 1.32.0／SDK 1.37.0 的源码及隔离 wheel 各通过 4 项实际服务用例。覆盖配置错误时零成员调用、业务输入不匹配时零接收方调用、原批准回执复用、Worker 替换及根／子 History 回放。首次受宿主沙箱限制无法创建本机服务，经授权在本机复验。两批原统一候选共八份制品的 SHA-256 校验通过。

见[编排指南](../../docs/orchestration.md#由成员发起的交接)及 [R11 能力清单](../../docs/remaining-work.md)。真实模型质量、Ubuntu 服务矩阵及 Temporal Session 绑定预检需独立验证。
