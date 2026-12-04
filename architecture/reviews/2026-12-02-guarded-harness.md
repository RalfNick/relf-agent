# Harness 请求与决策校验验收

`GuardedHarness` 把带身份的同步 `HarnessGuard` 组合进已有 `prepare` 和 `propose`。应用可通过独立 Agent、共享 Local／Temporal Runtime 或既有 Profile 工厂装配。规则会收到独立的请求或决策副本，成功返回 `None`，可用 `GuardrailRejected` 拒绝。引擎继续负责响应回执、审批、授权、预算、恢复和执行。
[SDK 用法](../../docs/harness-guards.md)

## 验收场景

- 请求规则拒绝后，主模型调用为零，执行额度开销为零。
- 最终输出或工具提案被拒绝后，原模型响应持久保存，工具调用为零。
- 工具筛选和校验组合后，本轮未提供的工具仍被拒绝。
- SQLite 重开和 Temporal Worker 替换后，原审批回执可重复读取，批准的工具只执行一次，调用参数仍为原提案的值。
- 不合规的惰性返回会拒绝。规则配置或入口漂移会触发固定发布检查。

源码及隔离安装的首轮邻近回归各通过 240 项。兼容复核发现新版工具筛选的身份判断对旧自定义 Harness 的 JSON 数组种类会引发 `TypeError`。保留复现，随后修正并补入回归。原指纹和包校验按各自制品保留。

最终源码和准确 wheel 的定向回归各通过 172 项。十份新请求、决策与审批 History 加两份原生结构化输出 History，在相同字节下分别通过 SDK 1.35.0 和 1.37.0 的回放。最终 wheel 的 516 个 Python 产品文件与源码逐字节一致。

最终诊断 wheel 为 `relf_agent-0.1.0a8+unified.20261201.1.guardharnessdiag.2-py3-none-any.whl`，SHA-256 为 `1dfe8dd877941346775632418be1887c66d49e0154c35aad13ed186ed8604418`。验收使用固定模型回复与本机 Temporal 服务。
