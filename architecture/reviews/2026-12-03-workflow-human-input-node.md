# 静态图的人工输入节点

Workflow 使用已有 `GraphNode(tool=...)` 与 `register_user_input` 表达确定的输入停点。节点绑定产生的问题必须符合原工具入参约束，回答通过原 `UserInputPolicy` 校验后成为下游可引用的节点结果。Local 继续使用原 SQLite Run；Temporal 由原父 Workflow 调度原子 Run。

Temporal 按工具显式注册 `workflow_node=True`，并启用既有普通 Workflow Tool 选项。发布仅包含选中的输入工具。Worker 使用原参数准备 Activity 执行宿主授权，History 核对请求、参数、工具和授权策略摘要后才暴露问题。原模型提议的授权证据沿用同一校验契约。专用 Tool Activity 的执行入口拒绝人工问题节点。

答复、重复答复、无效答复及取消仍由拥有问题的 Run 接纳。父级取消后观察实际子 Run 的终态，以确认问题已关闭。部署的准入与退役继续由原 Registry 管理。

## 诊断记录

- `.81` 的 Local 串行和并行场景已能使用原工具注册；Temporal 拒绝将输入工具放进图。保留该复现。
- 早期夹具曾把父级终态当成子级已经取消，并在 Worker 重连后继续引用旧 Session 句柄。修正后由原所有者验证关闭和退役。
- `.82` 的 Runtime／Profile 开关改变了三个已固定的 Coding Callable 指纹。最终实现改为按输入工具注册，保留先前 wheel。Registry 4 场景原先也把准入 Activity 当成多余派发，修正后保留准入并验证没有业务 Tool 或 Model Activity。

## 隔离安装与恢复

- `relf_agent-0.1.0a8+nodesessiondiag.83-py3-none-any.whl`，SHA-256 为 `f7bf2286260d6272d5ec81d64e1f90ddf9a232923691d98e0b680704007a3707`。552 个 Python 模块在源码、wheel 与安装环境中逐字节一致，`relf --help` 通过。先前测试包及四份原统一制品的摘要核对通过。
- 隔离回归以 `-W error` 运行，270 项通过、35 项跳过。覆盖 Local 串并行恢复、配置工厂、Schema、授权证据缺失，以及同一工具目录中未选择图节点能力的原输入工具。
- 使用同一安装包，本机 Temporal SDK 1.37.0 五项实际用例通过，包括无会话重连、取消、授权拒绝、普通 History Session 和 Registry 4 Session。SDK 1.35.0 的实际重连和授权拒绝两项通过。问题节点的 History 保留参数准备，公共部署另有准入；没有调度模型或实际 Tool Handler。
- 最终候选的 271 项 Coding Callable 指纹与原清单一致。远端 CI 和其他部署组合仍待验收。
- 两版 SDK 对同一 SHA-256 清单的 72 份 History 回放输出逐条一致。包含 59 份既有图／分支证据和 13 份本批父、子 Run 与 Registry 证据。各文件摘要复验通过。
