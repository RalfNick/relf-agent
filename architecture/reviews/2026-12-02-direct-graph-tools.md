# 在 Temporal 图中直接使用普通 Tool

本轮让 `GraphNode(tool=...)` 和原 ToolRegistry 在两个执行后端使用。Temporal 通过 SDK 或 Profile 的 `enable_workflow_tools` 显式选择该能力。模型为空的工具图也可运行。普通 Tool 沿原模型外审批和 ToolExecutor 端口处理，不用重复登记为 NodeExecutor。[使用说明](../../docs/temporal-managed-nodes.md#直接运行普通工具节点)

Temporal 为 Tool 的图节点分配原有子 Run，从固定工具成本预留额度。子 Run 先通过记录在 History 的准备 Activity 解析参数和执行纯入参规则，再以实际参数固定审批与 Action。真实派发继续由原 ToolExecutionOwner 管理，按原授权、业务效果日志及 ACK 协议结算。父级完成验证接收发布结果，原 Action 保留用于核验和补偿的数据。

## 复现和兼容

- 变更前，Temporal 宿主无法启用普通 Tool 图节点。补齐后验证同一个图和工具登记可分别交给 Local、Temporal SDK 和 Temporal Profile。
- 首轮嵌套用例把 Team 的成员输入信封当作普通工具参数。按成员输入契约显式绑定 `task` 后修正测试。非法工具输入也经原子 Run 的准备结果失败，因此没有创建审批或尝试派发。
- 第二轮发现纯工具子 Run 的父级证据误依赖私有别名前缀，因而拒绝真实普通 Tool 回执。父级仍检查原成员声明、Scope、Action ID、效果键和原子 Run，由既有身份公式验证证据。
- 一次 Worker 更换时，父级控制查询按默认 60 秒 Activity 期限挂起，15 秒测试观察窗口内未完成。原 History 表明工具执行和效果 ACK 已完成。后续测试显式设置 4 秒 Activity 期限，保留观察窗口、SDK 默认和历史记录。
- Coding History 兼容仅支持已经验证的完整前序指纹；当前 Worker 仍要求运行时注册原样匹配。

## 最终验收

- 源码专用环境和隔离 wheel 各通过同一组 191 项，零跳过。其中 10 项为普通 Tool 图节点专项。覆盖同定义 Local／Temporal、Profile 装配、默认值、Schema 与规则拒绝、授权范围、取消、Worker 更换、重复审批及写入回复丢失后的人工核验。
- 本机 Temporal Server 1.32.0 和 PostgreSQL 16.16 验证两条写入路径。正常和回复丢失两种情况各执行一次，最终 PostgreSQL 各有一条原始 `adopted` 回执，父级规则看到发布结果。测试服务均已停止。
- Temporal SDK 1.35.0 和 1.37.0 分别回放同一批 101 份 History，含 93 份既有记录与 8 份本轮记录。输入清单按逐文件 SHA-256 校验，输出逐行一致。
- 本机隔离 wheel 为 `0.1.0a8+nodesessiondiag.49`，SHA-256 为 `0e136ae9f2ed403d900eef0db0195d7bb706dda57379704dac31daab4ebe13cd`。532 个模块匹配当前源码与诊断版本。文档示例装配、依赖、CLI 版本、Ruff 和 Git 空白检查通过。原统一候选的四份制品哈希一致。
