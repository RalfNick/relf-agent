# 工具输出发布策略与原效果回执

本轮在原普通工具登记上提供 `ToolRegistry.project_output()`。策略随工具身份固定在 Release，使用 JSON Schema 校验已确认的工具结果，再用现有 Workflow 值绑定生成下游结果。Local 和 Temporal 在采纳原效果时执行同一规则。普通工具的模型消息及 Local 图直接 Tool 节点只使用发布结果。验收中的 Temporal 路径覆盖原生 Agent 工具。[接入指南](../../docs/harness-guards.md#工具输出发布策略)

原业务结果与回执保存在既有 Action 和效果日志中。拒绝可结束 Run 或发布固定错误，实际发生的写入仍能核验。Local Graph 的显式 `$effect` 补偿继续取得原效果证据。工具实时进度、具备访问权限的原 Action 读取和效果日志各有披露边界。

## 故障窗口与初始失败

- SQLite 子进程在 `tool_receipt_recorded` 已持久化时退出。另一进程恢复原 Run，过滤或拒绝按原 Release 采纳。业务 handler 仅执行一次，核验 handler 没有再次查询。取消分支保留终态并结算原效果。
- Temporal 在原审批后更换 Worker。验证通过、替换、拒绝，以及因回复丢失后由人工确认效果。重复命令返回同一审批或核验回执。
- 初版 Schema 接入沿用了仅接受对象的模型输出约束，导致表示拒绝所有值的布尔 Schema 无法登记，随后补齐声明边界。首次扩展回归另有一项夹具失败，补偿工具用了无法自动推断 JSON Schema 的裸 `dict` 注解。显式声明输入 Schema 后重跑同组，首次源码和安装失败记录均保留。

## 同场景对照

OpenAI Agents SDK 0.26.1 使用同一合成库存结果及固定模型。原工具先等待审批。批准后，使用工具输出 guardrail 的替换行为实现字段投影和固定错误，使用 tripwire 终止拒绝路径。三个场景各执行一次写入，后续模型分别看到选定字段、固定错误和零次续接。RELF 另对原效果的跨进程确认作独立验证。本次对照限于所选的工具输出行为。[OpenAI Agents SDK Tool guardrails](https://openai.github.io/openai-agents-python/guardrails/#tool-guardrails)

## 本机服务与制品证据

- 源码与隔离 wheel 各通过 **113 项**相同回归，含 **17 项**工具输出专项，零跳过。逐项测试标识与结果一致，包含两种 SQLite 进程恢复、图补偿及 Temporal Worker 替换等路径。
- Temporal Server 1.32.0 与 PostgreSQL 16.16 的独立探针，在审批前均无业务效果记录。三种输出策略各执行一次写入，原结果均在 PostgreSQL 进入 `adopted`，包括下游发布被拒绝的情形。
- 安装同一诊断 wheel 后，Temporal SDK 1.35.0 和 1.37.0 各回放同一批 77 份 History，含 70 份既有记录、4 份 Worker 恢复测试记录和 3 份 PostgreSQL 探针记录。两次逐文件 SHA-256 和回放结果一致。
- 本机诊断 wheel 版本为 `0.1.0a8+nodesessiondiag.46`，SHA-256 为 `8b94e3c147267596219c39bfd31cbf10fbce7aba8c4f163879b67f4218b94f7e`。531 个 Python 模块与工作源码及诊断版本一致。安装元数据、CLI 版本、依赖和改动文件 Ruff 检查通过。原统一候选的四份制品哈希一致。
- 本轮使用离线模型夹具与本机服务。测试 Temporal 与 PostgreSQL 已停止。公共发行、Ubuntu 远端组和真实业务模型另行验收。
