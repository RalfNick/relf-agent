# RELF 交互式 Agent 与 Coding 委托设计

| 项目 | 内容 |
| --- | --- |
| 版本 | 0.1 设计稿 |
| 日期 | 2026-11-29 |
| 状态 | Local 离线交互、Codex 文件审批及 Claude 单文件和有限多文件审阅发布已实现 |
| 适用对象 | RELF SDK、CLI、应用宿主、Local 与 Temporal 开发者 |
| 上位契约 | [AgentHarness](harness-runtime.md) · [Runner 能力](../specs/runner-capability-contract.md) · [委托 Coding Action](../specs/delegated-coding-action-contract.md) |

## 1. 目标

让使用者从一个入口发起 Agent、读到进度、处理澄清和审批，并在断开后接回原任务。Coding 是这条路径的首个复杂应用。离线 starter 应能演示完整交互，业务开发者可替换模型、工具、工作区和执行后端。团队可将受控的 Coding 委托作为 Workflow、Plan 或 Team 的一个动作。

保留两种执行方式。**原生 Agent** 由 RELF 驱动模型和工具循环，可独立选择 OpenAI Responses、Anthropic Messages 或其他合格 Provider。**委托 Agent** 由外部 Coding Harness 驱动内部循环，RELF 接受其为一个已有的受管理 Action，并按可核验的证据采纳。这两种方式共享应用入口和控制语义，能力查询分别给出经过验证的范围。

## 2. 公开实现与参考边界

| 公开依据 | 可确认的做法 | RELF 的设计取舍 |
| --- | --- | --- |
| OpenAI Codex Core 与 App Server，按 RELF 已使用的 `rust-v0.144.4` 对照 | Rust Core 包含会话、上下文、模型客户端和工具策略。App Server 管理连接与线程，以双向 JSON-RPC 提供 Thread／Turn／Item、事件、审批与控制。生成 Schema 和实际协议版本对应 | 复用这种交互分层。RELF 仍用 Session／Run／Action 做主身份，原生 Thread／Turn／Item 保存在适配器证据中。[Core 源码](https://github.com/openai/codex/blob/rust-v0.144.4/codex-rs/core/src/lib.rs) · [App Server 源码](https://github.com/openai/codex/blob/rust-v0.144.4/codex-rs/app-server/src/lib.rs) · [协议](https://github.com/openai/codex/blob/rust-v0.144.4/codex-rs/app-server/README.md) |
| Claude Agent SDK Python `v0.2.189` | 公开 SDK 子进程传输承接 CLI；双向控制传递权限回调、hooks 和 MCP 请求。一次结果返回后仍可能有后台任务 | 使用 SDK 的公开接口做候选适配，固定 SDK、CLI、能力和运行配置。将结果、实际静默和可恢复性分别验证。[传输源码](https://github.com/anthropics/claude-agent-sdk-python/blob/v0.2.189/src/claude_agent_sdk/_internal/transport/subprocess_cli.py) · [控制源码](https://github.com/anthropics/claude-agent-sdk-python/blob/v0.2.189/src/claude_agent_sdk/_internal/query.py) |
| Claude Code 官方交互、权限和检查点 | Skills 可按需加载，子 Agent 可使用独立上下文，权限规则有评估顺序。文件检查点只覆盖文档规定的变更来源 | 用既有 Skills／子 Run／上下文能力实现相近的使用体验。宿主批准、工具目录、工作区隔离和文件恢复明确分工。[交互机制](https://code.claude.com/docs/en/how-claude-code-works) · [SDK 权限顺序](https://code.claude.com/docs/en/agent-sdk/permissions) · [文件检查点](https://code.claude.com/docs/en/checkpointing) |

Codex 官方仓库使用 Apache-2.0。Claude Code 官方仓库标明保留权利，本设计参考其公开行为；Anthropic 另行发布 MIT 的 Python SDK 和 Apache-2.0 的 sandbox-runtime。SDK、沙箱源码及随 SDK 分发的 CLI 分别按各自许可处理。依赖接入先锁版本和分发来源，本设计未引入外部代码。[Codex 仓库](https://github.com/openai/codex) · [Claude Code 仓库许可](https://github.com/anthropics/claude-code/blob/main/LICENSE.md) · [Claude Agent SDK](https://github.com/anthropics/claude-agent-sdk-python) · [Sandbox Runtime](https://github.com/anthropics/sandbox-runtime)

## 3. RELF 的现有落点

| 边界 | 已有基础 | 本路线要补齐 |
| --- | --- | --- |
| 交互 | `AgentRun` 的状态、`pending`、审批、`send_input`、显式取消和事件游标 | 给 SDK 和 CLI 同一条可安装、可重连的操作路径，明确待办与最终状态 |
| 运行 | 纯 `Harness.prepare/propose`、每 Agent 能力绑定、Local／Temporal 原执行权威 | 共用交互投影及测试场景，能力不足在准入阶段给出明确原因 |
| 工具与环境 | 受管理 Action、Workspace 版本校验与回执、Artifact、Skills、Sandbox | 隔离区里的变更证据、用户预览和显式发布，覆盖过期、冲突与恢复 |
| 外部 Coding | 已有固定协议的 Codex Runner、启动证据、容器和关闭治理，选定 Local／Temporal 组合有验收 | 先接入可安全展示的进度和结果。当前 Runner 拒绝未支持的原生交互请求，独立增量再支持经验证的请求类型 |

现状和组合范围分别参见[Agent API](../../docs/agent-api.md)、[持久用户输入](../../docs/user-input.md)、[增量流](../../docs/agent-stream-updates.md)、[Workspace 写入](../../docs/workspace-writes.md)、[本地 Coding](../../docs/local-coding-delegation.md)及[Temporal Coding](../../docs/temporal-coding.md)。历史冻结包的能力以各自验收记录为准。

## 4. 组件与责任

~~~mermaid
flowchart TB
    Client["SDK / CLI / 应用界面"] --> Facade["Agent / Session / AgentRun"]
    Facade --> Authority["Local Coordinator 或 Temporal History"]
    Authority --> Facts["原 Run 事实、回执和事件游标"]
    Facts --> Facade
    Authority <--> Native["原生 Harness 与受管理模型步骤"]
    Native --> Provider["ModelProvider"]
    Authority --> Policy["权限、工具目录与环境准入"]
    Policy --> Tools["ToolExecutor"]
    Policy --> Delegated["受管理 Coding Action"]
    Delegated --> Runner["Runner 适配器与进程所有者"]
    Runner --> External["Codex App Server / Claude Agent SDK"]
    Runner --> Journal["启动、原生观察与停止证据"]
    Journal --> Authority
    Tools --> Artifact["工作区版本 / Artifact / 效果回执"]
    Runner --> Artifact
    Artifact --> Authority
~~~

- **命令与状态。** 一个 Run 由提交时选定的执行权威管理。Session 注册和持久 Turn 顺序复用原后端，默认按既有占用规则处理并发。Facade 和服务重用原命令回执。缓存、UI 和消息运输只负责读取或交接。
- **运行模型。** 纯 Harness 继续提出决策，受管理阶段装配项目指令、完整工具组、RAG／记忆和摘要。Coding 委托的内部上下文由外部 Runner 持有，RELF 保存自己发出的 ContextSnapshot、可验证产物和已知原生定位。子 Agent 的上下文、工具和预算由父 Release 约束。
- **集成策略。** 首选在现有 Python SDK 上添加薄交互入口和适配器。单独通用 App Server 会新增协议和生命周期成本，等 CLI／应用共用的需求有证据后再评估。直接内嵌外部 Core 需要随上游构建链升级，并将单厂商执行模型带入通用层，因此保留独立进程适配。
- **命名。** 公共入口沿用 `Agent`、`Session`、`AgentRun` 和 `Runtime`。组件组合沿用 `AgentHarness`。Claude 集成归入 Coding Runner，Anthropic Messages 归入 `ModelProvider`。两种依赖分别配置与验收。

## 5. 交互、权限与恢复

| 路径 | 拟议契约 | 恢复与拒绝条件 |
| --- | --- | --- |
| 提交、等待、重连 | 提交接受稳定 `command_id` 并返回原回执和 `RunRef`。界面通过状态、待办和原 `EventCursor` 重新读取。观察断开或超时只退出当前观察 | 相同命令、相同请求找回原回执。绑定变化时保留原 Release。游标失效时读快照并按后端给出的可读水位重新订阅 |
| 增量展示 | 继续通过 `AgentRun.stream_updates()` 投影，保留 `authoritative` 标记。原生 delta 可合并、截断并发出 gap。凭据、私有参数、原始推理和任意 stdout 默认排除 | 慢消费者脱离业务执行。终态、审批与效果以原持久事实为准。带 gap 的 UI 先重读原状态 |
| 澄清与后续输入 | 首批复用 `pending()` 和 `send_input`，绑定待办 ID、摘要和必要状态版本。一般追问在空闲后提交新 Turn | 过期、跨 Scope 或版本不符的回复拒绝。自由同轮 steering 等到能定义稳定安全点、采纳顺序及重放规则后单独设计 |
| 权限与原生审批 | 合并宿主授权、原 Release 的能力上界、工具效果和环境限制。可拦截的原生请求绑定 Scope、Run／Action、参数摘要、当前会话或进程 epoch 及期限 | 宿主禁用路径直接拒绝。只有当前原生请求可消费批准。参数变化、旧 epoch、未知请求类型或能力不足均拒绝或进入原核验 |
| 停止与失败 | 标记取消意图、原生受理、真实处理器退出、业务效果核验四个事实。记录使用量来源及未知项，按原预算和容量约束派发 | 启动回执丢失时检查原资源，启动与后续写效果保留原身份。停止未确认时继续占用原资源。恢复只能走冻结的 Runner、协议和环境 |

Claude SDK 的 `can_use_tool` 只收到按该配置实际走到回调的请求。固定 Profile 需独立证明原生规则、内置工具、hooks、子 Agent 和 MCP 的有效权限，首期选只读场景。需要逐操作治理的写入走 RELF 已受管理的工具。默认注册只读项目能力，仓库说明与 Skills 只贡献上下文，宿主显式注册能影响执行的策略和工具。[Claude Agent SDK 权限顺序](https://code.claude.com/docs/en/agent-sdk/permissions)

允许修改时，Coding Runner 只写其隔离工作区。交付物可包含尺寸受限、有归属和摘要的 diff 与验证结果，首批由用户检查。后续显式发布复用 Workspace 的版本比较、审批与原效果回执，批准绑定基线、路径、内容摘要和目标工作区。首次只验收单文件发布。恢复文件版本也走受管理写操作，API、数据库、部署和远程副作用各自使用业务核验或补偿契约。[Workspace 原契约](../../docs/workspace-writes.md) · [Claude 文件检查点边界](https://code.claude.com/docs/en/checkpointing)

## 6. 分批开发和验收

| 顺序 | 本批范围与现有入口 | 通过条件 |
| --- | --- | --- |
| 1 · 离线交互闭环 | 在现有 CLI／SDK 打通一个项目诊断任务。复用 `AgentRun`、游标、待办、原审批和只读 Workspace。用可替换的离线 Provider 演示。示例提供运行、断开、找回和控制四步 | 安装包外执行。断开观察后按原游标续接，跨进程找回待办；重复提交／审批得到原回执，单个测试业务效果只发生一次。Scope 错配、游标过期、展示截断和真实取消分别验证 |
| 2 · 受控 Codex Coding | 使用已固定的 Codex Runner。先让用户拿到可安全展示的执行状态、原审批归属、最终 diff／Artifact 和停止诊断。后续选择一类原生控制请求做独立契约 | App Server 版本和 Schema 配套。验证握手、恢复原句柄、迟到消息、进程重启、未确认启动和证据留存。进入原生审批时追加迟到批准用例。真实 Codex 的端点、认证、任务质量和耗时单独记录 |
| 3 · Local Codex 文件审批 | 显式 Runner 使用原 Action 登记一次原生文件变更决策。批准或拒绝通过原 `approve` 命令登记，回复只能交给当时在线的原请求 | 请求、文件摘要、连接代次、期限与原 Release 和 Action 一起绑定。回复前持久化单次发送许可。断线、替换、过期或取消走原停止／核验路径，冷恢复可取原回执 |
| 4 · 受限 Claude 适配 | 用官方 Python Agent SDK 做可选只读 Runner 验证。先复用现有 Runner 契约和共享用例，SDK／CLI／沙箱分别固定与预检 | 验证允许／拒绝／回调覆盖、超时、原生子任务关闭、断线和未知结果。实际可用能力进入矩阵。两个适配器具备可验证共性后，再提取稳定的公共适配接口 |
| 5 · Temporal 与编排 | 将经过本地验证的交互子集接入现有 History、原 Worker 版本／队列和相应父子编排。逐项验证范围再扩大 | 安装后的真实服务通过崩溃恢复、旧 History 回放、A → B → A Worker 演练、父子取消和预算／容量。保持原故障门禁和隔离安装。旧 Run 使用相应 Release |
| 6 · Claude Worker 失联恢复 | 有原 Docker 控制面和 PostgreSQL 日志的替换 Worker 通过原 Action 查询退役。真实模型使用单独的合成输入验收 | 原 Worker 退出后仅定位、停止、退役原容器。回执丢失后读取已存证据，无可信证据时保留待核验。回放原 History，原任务不重跑 |
| 7 · Claude 宿主模型出口 | 无网络容器通过原生租约下的 Docker exec 通道接到宿主。宿主授权固定端点、模型和请求额度 | Local 和 Temporal 跑真实模型成功、取消与原容器退役。Worker 失联后通过原 Action 收尾，复验 History 和隔离安装 |
| 8 · Claude 单文件审阅发布 | 原顺序 Workflow 中隔离起草和真实发布分别使用原 Tool Action。宿主记录单文件基线，审阅绑定 Workspace 的原版本和候选正文 | 现有 Workspace 工具执行 CAS 和回执核验。验证批准、拒绝、重复审批、取消、Worker 失联与 History 回放 |
| 9 · Claude 多文件分步发布 | 隔离容器给出固定顺序的候选，宿主集中展示 diff。每个文件由原 Workspace Action 单独审批并提交 | 前项回执通过原执行权威后才开启下一项。验证版本冲突、部分发布后失联、重复审批、取消和 History 回放 |
| 10 · 多文件受控回退 | 从已结束的发布 Run 与已确认 Workspace 回执生成逆向 diff，再提交独立顺序 Workflow，逐文件审批 | 验证发布版本校验、重复审批、取消、Worker 失联及 History 回放。原发布与起草保持原执行记录 |

第 1 批提供 **原生只读诊断 → 澄清 → 受审批的测试登记 → 冷重连核验**。使用安装包生成 CLI／SDK 示例，每条命令可以在独立进程执行。[离线交互教程](../../docs/interactive-starter.md)

第 2 批提供 Local Codex 的原 Action 进度、已采纳产物清单及停止诊断。默认 Runner 的文件变更请求仍按固定协议验证失败关闭。[Coding 观察与恢复](../../docs/codex-coding-observation.md)

第 3 批提供可选的 Local 文件审批 Runner。原生回复出站前，原权威用一次事务消耗批准。审批回执、发送事实、停止证据和工具效果分别记录。[文件审批契约与使用](../../docs/codex-file-approval.md)

第 4 批使用固定 Claude SDK Worker 和原 DockerSandbox。许可、停止证据及候选结果仍由原 Local Action 保存。选择的文本快照通过单一内存 MCP 工具读取，实际服务验证单独进行。[Claude 只读契约与使用](../../docs/claude-readonly-runner.md)

第 5 批在真实 Docker 中完成固定 Claude SDK／CLI 的离线门禁，接入现有 Temporal ToolExecutionOwner 和 PostgreSQL EffectJournal。原 History 仍负责执行准入、父子取消和结果采纳；只在原 DockerSandbox 停止证据确认后报告实际执行结束。[固定门禁与 Temporal 装配](../../docs/claude-readonly-runner.md#temporal-与图编排)

第 6 批在原 Tool Action 上增加显式的跨 Worker 查询。Docker 真实停止先持久化证据，再删除原容器。原 History 仍独占执行、取消和结果采纳，恢复只核验该次执行。在线只读单例和离线恢复分别验收。[Worker 失联恢复与模型验收](../../docs/claude-readonly-runner.md#worker-失联后的停止与恢复)

第 7 批的 Claude 容器保留网络隔离和原审批身份。宿主代理只在实际容器所有者持有租约时接收单一 Messages 协议，原生恢复继续沿 PostgreSQL 停止证据与 History 路径收尾。[宿主模型出口](../../docs/claude-readonly-runner.md#宿主受控模型出口)

第 8 批将 Claude 的隔离单文件候选接入原 Workspace 发布工具，分开批准起草与发布。审阅界面重算原待批摘要。原执行权威负责采纳候选、记录审批和保留恢复证据。[单文件装配与验收](../../docs/claude-file-edit.md)

第 9 批用同一顺序 Workflow 承载多个候选，逐文件采用 Workspace 的版本约束和原效果回执。后续文件遇到冲突时，前项仍能按原 Action 查证。[多文件装配与恢复](../../docs/claude-multi-file-edit.md)

第 10 批基于原回执中确认的文件版本执行回退。逆向 diff 固定原内容、目标版本和来源，批准绑定回退 Run 的原 Action。Local 与 Temporal 分别沿原执行和效果核验契约推进，回退无 Runner 或模型依赖。[回退装配与恢复](../../docs/claude-file-rollback.md)

后续首用评价记录从安装到找到原待办的命令数、恢复成功与失败原因。真实 Coding 评价另固定任务、允许的工具／工作区、验证脚本、失败与取消样本，并报告成功率、用量和延迟。离线协议成绩和真实任务成绩分别登记。

本路线映射 [R01–R26](../../docs/remaining-work.md#2-分层剩余清单) 中的入口与能力包 R02／R07、工具与 Runner R12／R13、控制与交互 R21–R23，以及兼容与评价 R25／R26。代码变更、能力矩阵与制品验收按批登记。稳定性候选的 Ubuntu `remote-contracts` 沿用其固定快照与独立门禁。
