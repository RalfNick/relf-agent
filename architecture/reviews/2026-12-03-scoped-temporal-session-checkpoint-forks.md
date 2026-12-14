# Scoped Temporal Session Turn 的检查点分支

静态图或动态 DAG 的 Turn 在原 Session Coordinator 采纳终态后可启动独立分支。源 Run 提供节点采纳值、原 SDK 执行实例和该 Turn 入场时冻结的会话快照。读取端再核对原 Coordinator 的 Turn 登记、绑定和 SDK 父执行实例。

首次调用复用 scoped Command Registry 固定命令、目标和请求摘要。目标 Coordinator 核对登记，重新读取源证据并写入自己的 History，再用原 Session 调度流程启动首个业务 Turn。分支的特殊 Workflow 类型分别固定 Coordinator 和首个子 Run。子 Run 校验证据摘要、会话身份、输入及预算后，使用原图调度器，后续 Turn 沿用普通 Workflow 类型。

原审批和效果记录由源 Run 保有，分支已有节点复用已采纳的值。重复调用根据原登记向目标 Coordinator 获取回执，无需重新读取源节点。后续 Turn 可读取分支自己的会话历史。

## 诊断与证据

- 初次旧包复现暴露多 Turn 测试夹具重复用了全 Scope 审批命令。使用按 Run 生成的命令后，`.74` 按预期拒绝 Temporal 分支选项。
- 初次源码验证遇到内存 manifest 的元组和 History 的 JSON 数组表示差异，固定为比较规范摘要。之后源码完成静态图和退役 DAG 两条实际服务路径。
- 本机服务和隔离包记录保留在 `dist/framework-temporal-session-fork/`。使用见[会话指南](../../docs/session-api.md#从-scoped-temporal-session-turn-建立分支)。

## 隔离安装验收

- 安装候选 `relf_agent-0.1.0a8+nodesessiondiag.75-py3-none-any.whl`，SHA-256 为 `e99387557964b07fa924e1ddd90864796a607bdf1e313368cddc8a358d8ae6de`。隔离回归 266 项通过，1 项跳过。修改的 8 个产品模块与该包逐字节一致，Coding Callable 清单与 `.74` 一致。
- 本机 Temporal 服务下，SDK 1.35.0 的新分支场景通过 2 项。SDK 1.37.0 通过 8 项，涵盖新分支、既有会话和原 Registry 4 配额回归。另有 1 项通过，验证未登记的目标 Coordinator 无法启动业务 Turn。
- SDK 1.35.0 和 1.37.0 分别成功回放同一批 236 份 History，其中 230 份来自既有回归，6 份来自新分支场景的源 Run、分支 Coordinator 和分支 Run。两版 SDK 使用同一份 SHA-256 清单，回放结果一致。
- 原统一候选 4 份制品重新核对 SHA-256，均通过。公共部署 Registry 4 的 Session Turn 分支、外部 Session 数据绑定和原生模型续接仍未验收。
