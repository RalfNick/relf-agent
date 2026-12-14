# A2A 动态 DAG 计划读取与修订

`tasks/planRevision` 和 `tasks/patchPlan` 分别由宿主启用，并通过 `urn:ralf:a2a:workflow-plan:v1` 宣告。两项默认关闭。宿主通过已认证的 Scope 选定原执行权威，客户端核对响应中的 Task、计划版本和命令身份。[调用与配置](../../docs/http-run-controls.md#inspect-and-patch-an-adopted-dynamic-dag)

读操作返回已采纳计划的节点、依赖和摘要。修订使用原 `DAGProposal`、预期修订和命令 ID，由 SQLite 或 Temporal 校验并保存原回执。客户端在响应丢失后按原参数重试。已派发的问题、原子 Run 和已确认操作继续由既有执行契约负责。HTTP 审计只保存脱敏引用。

## 诊断与恢复

- `.84` 隔离安装中的失败证明宿主缺少这两项能力。源码首轮测试保留了三类夹具错误，分别涉及 A2A 消息输入绑定、关闭拥有活跃任务的宿主，以及 SQLite Inbox 使用了异步上下文管理器。最终用例按原 A2A 输入结构绑定，等待活跃任务停在人工输入边界后关闭宿主，并按同步契约关闭 Inbox。
- 首轮隔离广测也保留了本机套接字受限和打包夹具缺少源码的失败。复验允许 HTTP 夹具使用本机回环端口，并在构建快照中单独运行需要重建 wheel 的两个 starter 用例。
- Local 通过 ASGI 复现修订已应用、响应丢失和服务重开。原命令可重复取回回执。过期修订、冲突命令和其他 Scope 的改动请求被拒绝。原人工问题可继续回答，下游工具只执行一次。
- 本机 Temporal Server 1.32.0 上，两版 SDK 均验证 A2A 应用重开和 Worker 更换，保留原问题、答复路径和下游结果。远端服务矩阵与部署验收需分别提供证据。

## 安装和回归结果

- 诊断 wheel `0.1.0a8+nodesessiondiag.85` 的 SHA-256 为 `a1c80ebd0fb2d9dcd8ce717d330b42438f7d142ebc1ec05b7eba41586e09a880`。553 个 Python 模块在源码、wheel 和隔离安装中逐字节一致，`relf --help` 通过。`.84` 和四份原统一制品校验通过，271 项 Coding Callable 指纹与原清单一致。
- A2A 及受影响编排回归使用 `-W error`，172 项通过、20 项条件跳过。新增专项使用已安装的同一 wheel，SDK 1.37.0 的 10 项全部通过，SDK 1.35.0 另通过实际 Worker 更换场景。
- 两版 SDK 对同一 SHA-256 清单的 85 份 History 逐份回放，日志一致。其中 81 份来自先前验收，4 份来自本批两次实机验证的父 Run 与问题子 Run。本轮专用本机 Temporal 已关闭。
