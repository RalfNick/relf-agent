# 可替换端口与版本化配置装配

**2026-11-05 节点装配：** Local 已验证可选 `workflow_executors`，见[节点指南](managed-async-nodes.md)及[原验证包](../architecture/reviews/2026-11-04-managed-async-nodes.md)。当前源码另支持由 `TemporalProfile`／`TemporalRuntimeBuilder.abuild` 显式装配同一 Registry，默认 identity 和同步／异步工厂复用原资源台账，见[Temporal 节点](temporal-managed-nodes.md)。后者限于无会话组合，源码／准确隔离 wheel 各13项真实 Service 与各690项同组回归已通过，原完整源码回归为15479通过／1失败／908跳过；唯一失败确认为旧 ACK 测试夹具缺少 `_manifest`，仅补夹具后源码／准确安装原模块各8项通过，产品459文件未变，未重跑整轮，见[本批验收](../architecture/reviews/2026-11-05-temporal-managed-nodes.md)；原包和下方 a8 历史范围保持。

**当前a8准备（2026-10-26）：** 纳入`ac92006`／`7e9fac1`的既有扩展失败清理修复，不增加或关闭长期R项。新制品、安装／平台资格与外部待办见[a8清单](alpha8-validation-status.md)及[唯一交付摘要](implementation-status.md#当前交付摘要)。原a7、私有维护验证包与下方各历史批次的成绩不授予a8。本轮仅本地提交，不推送、触发远端CI或公开发布。

先用一个 JSON／TOML 文件装配已有的模型、工具、上下文和数据组件。默认使用本地 SQLite 与单 Coordinator；本教程不要求远程数据库或调度服务。配置文件选择显式注册的组件，不能替代运行中的组件或新增执行权威；旧任务按已接受的版本恢复。

## 1. 无需修改 Python 的离线开始路径

```sh
relf init my-config-agent --template config
cd my-config-agent
python -m agent_app --input hello
relf --config runtime.toml run --spec agent.toml --input question --command-id question-001
```

模板生成运行配置、Agent 声明与可编辑工厂。默认 Provider 是明确标记的 offline-echo，返回输入与版本标签；它验证装配和恢复，没有模型推理、网络或收费调用。

`runtime.toml` 保留 assistant 的 1／2 两个版本。仅修改 `[default]` 的 version 到 2：新命令使用 config-v2，之前提交的 Run 仍使用 config-v1。相同 command_id 和请求始终找回原回执，不把原 Run 升级。

config 模板的应用入口默认使用固定命令 ID `config-demo`。改输入或希望用新默认执行一项新任务时，显式提供新的 ID：

```sh
python -m agent_app --input '另一项任务' --command-id task-002
```

相同 ID、相同输入是重放；相同 ID 改输入会返回 `idempotency_conflict`。同一输入需要按新版本重新执行时也应使用新 ID，不要改写旧 Profile。model 模板默认 ID 为 `model-demo`，遵循同一规则。

```sh
python -m agent_app --input pending --command-id pending-001 --submit-only
relf --config runtime.toml resume RUN_ID
```

将 RUN_ID 替换为实际提交结果。跨工作目录时使用同一绝对数据库和配置路径。配置中的相对资源路径以配置文件目录解析；数据库路径在 router 构造时固定。SDK 注入自定义 builder 时，由 builder 的 base_dir 决定相对资源路径。

## 2. 配置形状与版本

运行前可用 `relf --config runtime.toml preview --spec workflow.json` 检查默认
Profile 的声明，并列出工作流拓扑。此入口只调用内置声明验证器。使用自定义
Registry 的 SDK 应用也可调用 `RuntimeBuilder.validate_profile(profile)`。
[预览用法](static-workflows.md#提交前预览编排)

```toml
schema_version = 1
[default]
name = "assistant"
version = "1"

[[profiles]]
name = "assistant"
version = "1"
[profiles.providers.default]
adapter = "offline-echo"
[profiles.providers.default.config]
label = "example"
[profiles.components.recall_policy]
adapter = "bounded-recall"
[profiles.components.recall_policy.config]
max_pages = 1
```

JSON 使用同样的 schema_version/default/profiles 结构。本节 schema_version=1 的基础 Profile 包含 name、version、providers、components；每个组件包含 adapter 和可选 config。每 Agent 的 binding_components 使用已有 schema_version=2 声明，不能直接放入版本1目录。配置是有限 JSON；重复 JSON 键、未知字段和未注册适配器被拒绝。配置文件上限 1 MB，不执行 Python、不动态导入插件，也不使用 eval。

本批维护 SDK 允许 Local Profile 显式声明 `providers = {}`，用于仅由 Tool／Transform／NodeExecutor 构成的有限流程，见[安装后异步工具示例](managed-tools.md#安装后配置异步-tool-流程)和[受管理异步节点装配](managed-async-nodes.md)。providers 字段仍必填；实际 Agent 节点必须能解析出有效 Provider，缺失时在 Run 接受前拒绝。空映射没有隐式模型，也不改变非空 Profile 的规范化或身份。2026-11-05 源码的 TemporalProfile 仅在显式声明 `workflow_executors` 时允许空 Provider 映射；不开放普通 Tool／Transform 图。旧 SDK 不支持这些新声明，不能用旧包恢复它们。

`RuntimeProfile` 保存独立配置快照，读取 providers/components 返回副本。`RuntimeCatalog.register` 不允许相同 name/version 对应不同内容；`set_default` 只改变新任务选择。原 Run 保存 profile 身份摘要，`resolve` 必须精确匹配。应保留原声明、原适配器代码版本与原数据；Catalog 不归档 Python 代码、外部服务或数据库，也不自动迁移它们。

## 3. 默认组件与显式扩展

| 配置位置 | 内置 adapter | 说明 |
| --- | --- | --- |
| providers.ALIAS | offline-echo / 已交付的模型协议适配器 | 离线回显与明确模型协议；adapter 名称、能力及限制见[模型指南](model-adapters.md) |
| components.tools | empty | 无工具；自己的 Python 工具通过注册工厂提供 |
| components.context_assembler | default | ContextAssembler，当前不接受配置参数 |
| components.harness | native | NativeHarness |
| components.tool_executor | python | PythonToolExecutor，使用已构造的工具注册表 |
| components.workflow_executors | identity | 构造含 identity 异步节点的 NodeExecutorRegistry；仅空工厂 config，完整 JSON 输入复制；Local 选中注册固定身份，Temporal 显式发布固定全部注册，当前源码／准确节点验证包的有限范围见[验收](../architecture/reviews/2026-11-05-temporal-managed-nodes.md) |
| components.conversation_resource | colocated-session | 宿主复合根会话；仅 namespaces/default_namespace，同执行连接；构造不升级数据 schema |
| components.session_store / memory_store | sqlite / in-memory | 默认省略时共享执行库；显式 sqlite 可指定 path |
| components.recall_policy | bounded-recall | facts/session 的 RecallQuery 与 max_pages |
| components.recall_planner | fixed | FixedRecallPlanner，接收相同查询配置 |
| components.knowledge | sqlite-lexical | SQLite 知识库与词法 Retriever；默认路径为执行库 + .knowledge.sqlite |

未声明的原生组件使用既有默认实现。in-memory 是临时数据，不能当成重启后可恢复的记忆；默认随机后端身份会在重建时拒绝旧 Run，不建议用于版本切换。知识声明创建存储和检索器，不自动导入文档；摄入与向量配置见 [RAG 教程](recall-and-rag.md)。

```python
from relf_agent import ComponentRegistry, RuntimeBuilder

registry = ComponentRegistry()


def my_provider_factory(config, context):
    # my_provider 是应用按其生命周期管理的 ModelProvider。
    return my_provider


registry.register("provider", "my-model-v1", my_provider_factory)
builder = RuntimeBuilder(registry)
# 在 Profile 的 providers 中声明 adapter="my-model-v1"。
```

同步工厂签名为 `(config: dict, context: BuildContext) -> component`，必须同步完成构造；组件本身可以提供异步模型／记忆方法。dev13 的 register_async 与 abuild 提供显式异步组件构造，见[异步装配](async-assembly.md)；同步 CLI/ProfiledEngine 不选择该执行入口。context 提供固定 db_path、scope、store、base_dir，以及先构造的 tools。应用注册的 factory 可以捕获 SDK 客户端、工具实现和自定义检索器，配置文件只选择已经注册的标识。

各 adapter 的返回对象仍需满足原端口契约和真实 identity/backend_id；配置摘要不能替代组件的版本、Scope、CAS、去重和恢复语义。dev14 内置 async redis/postgres Session/Facts 工厂及 postgres-lexical/postgres-qdrant 知识工厂，使用 abuild；配置见[远程数据指南](remote-data.md)。

## 4. 模型凭据

Chat adapter 接收 model、base_url、max_output_tokens、token_parameter、timeout 和 api_key_env。api_key_env 默认 OPENAI_API_KEY；指定其他变量后，不回退到默认变量。密钥只在构造时从环境取得，不进入 Profile 或 Run Manifest。内嵌 api_key 等未知字段在构造前拒绝。

模型适配器还提供各自支持的生成参数、stream 和能力限制；省略配置保持原默认身份。chat-completions／deepseek-chat 接受显式布尔 `json_mode=true`，在非流式请求中发送原生 JSON-object 格式；必须在提示中要求 JSON，不能与 `stream=true` 或显式 `.stream()` 合用。JSON 模式不代替输出 Schema 或业务正确性校验。凭据、协议与 model 模板见[模型指南](model-adapters.md)。`gemini-content` 文本适配器不能通过 tools=true 启用函数；需要工具时选择已有的 `gemini-functions` 并按[续接指南](model-continuation.md)显式配置。

自定义工厂也应使用环境或应用的凭据服务；配置声明属于需要保留的非秘密数据。SDK 无法识别自定义任意字段是否含秘密，不能把秘密塞进自定义 config。接入真实 Provider 后可能产生收费调用；真实模型的小规模测试结果见[质量报告](live-model-quality.md)；离线模板不会自行发起模型调用。

## 5. 历史恢复与生命周期

`ProfiledEngine(catalog, db_path, builder=..., scope=..., reader=...)` 实现公共执行契约。submit 的只读回执查找先于新默认装配；drive／approve／cancel／reconcile 根据原 Run 的 profile 选择原组件。缺少或改写旧版本返回 DefinitionMismatch，观察仍能进行。未保存 profile 的历史 Run 必须显式提供原 legacy_factory，不能自动套用当前配置。原有不带 --config 的 Local SDK／CLI 行为仍保留。

当前 router 一次保留一个本地执行实例。切换版本时先关闭空闲旧实例；正在 drive、真实工具或记忆线程尚未结束时拒绝切换，旧所有者保留租约。它不修改正在执行对象，不实现热切换、队列、多 worker 或分布式调度。

`BuildContext.own(resource)` 只接管显式声明的同步 close 资源，去重后逆序清理；close 必须返回 None。RuntimeInstance 先关闭引擎，成功后才关闭附属资源。附属关闭失败时实例已停止，只允许重试 close；已完成清理的资源不再关闭。构造或清理失败的 RuntimeBuildError 提供 cleanup 句柄，可在故障解除后重试 `.cleanup.close()`；未返回的工厂内部资源仍由工厂自己负责。

a7 后维护源码中，`build`／`abuild` 在探查候选的关闭接口前就保留原实例和资源；即使 `close` 属性读取失败，也不能提前关闭 Store／客户端或丢失重试入口。被拒绝的 Builder `cleanup` 句柄只用于排空和关闭，不接受 `submit`／`drive`／读取／控制等业务访问。`ProfiledEngine` 对配置工厂和原历史工厂使用相同的失败清理规则，校验中断也会清理；关闭失败时阻断新运行，调用路由器 `close()` 重试。正常已接受实例因仍在运行而拒绝同步关闭时，仍可取消原 Run；这与失败装配后的清理句柄不同。范围和证据见[稳定性维护记录](../architecture/reviews/2026-10-25-runtime-failure-ownership.md)。原 a7 包不含本段维护修复。

a7 候选纳入同步 `build` 的中断修复：工厂抛出 `KeyboardInterrupt`／`asyncio.CancelledError`／`SystemExit` 时，也清理已登记资源；清理成功后原样传播中断。关闭 Engine 或附属资源时再次中断，返回 `RuntimeBuildError.cleanup` 供重试；Engine 尚未关闭时仍保留租约。原冻结 a6 包不包含此修复，原失败与修复见[维护记录](../architecture/reviews/2026-10-24-alpha6-review-fixes.md)，新包资格见[a7 清单](alpha7-validation-status.md)。

async close 客户端可以在 abuild 中用 own_async 注册，通过 async with/aclose 管理；不能直接传给同步 own 或 build。未登记客户端仍由应用管理，见[异步资源指南](async-assembly.md)。服务仍应停止新请求，完成／取消自己的 Task，等待 `wait_for_threads`，再关闭 runtime。自定义执行后端须实现同样的执行归属和关闭语义。

ExecutionStore 的操作必须同步；CoordinatorLease 的 acquire/release 和 Store.close 只有真正完成后返回 None 才有效。async、generator、上下文管理器或其他惰性返回值不会被引擎等待或进入。关闭未完成时保留租约、禁止继续执行，修正适配器后可重试 close；存储已关闭时只重试租约释放。

## 6. 扩展知识上下文与召回规划

`KnowledgeContextPort` 包含 identity、limit、max_chars、async references/validate。可以直接实现它，不必继承 KnowledgeContext。引用必须是有限 JSON 记录，来源有效性由 validate 明确检查；SDK 保留额度、固定发布、最终有效期与原快照重试检查。默认 Facade 的来源协议见 RAG 教程。

`RecallPlanner.plan(scope, namespace, session_id, text) -> MemoryRecallPolicy` 是同步纯策略，可按 Agent／输入选择查询。不能执行 I/O 或状态提交。每个新模型 Action 只规划一次，实际查询保存在 context_manifest；未知恢复不重新规划，不替换原查询或原引用。recall_policy 与 recall_planner 互斥，MemoryRecallPolicy 仍是配置 DTO。

## 7. 执行与诊断端口

ExecutionEngine 定义 submit、async drive、status/events、approve/cancel/reconcile、async wait_for_threads 和同步 close。CLI --factory 按方法契约接受代理或自定义实现，不要求继承 LocalEngine，也不要求暴露 .store。

a7 后维护源码补齐了自定义 Engine 的校验失败清理：普通属性读取错误返回配置错误，中断在同步关闭完成后原样传播；关闭受阻时保留 `RuntimeBuildError.cleanup` 供重试，不提前释放原租约。包括 `close` 属性临时抛 `AttributeError` 的情况，也不视为已经清理。工厂返回前的自有资源仍由工厂负责；不支持的异步关闭不会自动执行。该修复尚未进入 a7 原包，范围和证据见[维护记录](../architecture/reviews/2026-10-25-cli-factory-cleanup.md)。

可选 RuntimeDiagnostics.diagnostics 返回 RunDiagnostics(snapshot, manifest, release_digest, budget, workflow=None)，用于丰富文本报告；没有时输出普通结果。默认 LocalEngine、SQLiteRunReader 与 ProfiledEngine 使用相同 Workflow 投影，包含图计划、节点状态与并行分支 Session，隐藏内部执行 frame；配置方式的文本 run/resume 同样显示节点。CLI status/inspect/events 仍是默认 Scope 的只读 SQLite 观察，不通过自定义工厂执行远程读取。SDK 可通过 RunReader 接入自己的读端口；当前只交付 SQLiteRunReader 默认实现。

## 8. 兼容与剩余工作

dev8 保留 local-4、执行 Schema v1、默认 Manifest 与调用方摘要。只有显式启用 planner/profile 才增加对应身份。默认 dev7 Run 可用原 Local 工厂续跑。已接受的 Profile 不能被原地修改，也不能用新版本替换恢复。

默认 SQLiteRunReader 在激活运行实例前查询 submit／approve／cancel／reconcile 原回执，按可信 Scope 和完整调用参数校验。重放不会关闭正在执行的新版本，也不要求旧 profile 仍可装配；参数变化仍报 idempotency_conflict。自定义 RunReader 可实现 CommandReceiptReader 获得控制回执的独立读取；仅实现基础端口时，控制请求交给原实例处理。diagnostics 是可选能力，缺失时 CLI 仍输出普通结果。

自定义读端口的回执查询须同步返回 `None` 或已完成的 `CommandReceipt`。路由层核对 command_id、kind、控制请求的 run_id、耐久记录与采纳状态，并检查有限 JSON 后返回独立副本；错误类型、惰性对象或错目标回执返回 `validation_error`，不会作为“缺失回执”而继续装配执行实例。只有 `None` 表示读端口没有可返回的回执。已记录的控制拒绝照常重放，提交回执需支持原 RunHandle 语义。来源真实性、Scope、完整请求摘要及原始耐久事实仍由读端口与执行权威保证。修正适配器后使用原 command_id／请求重试；此为 a8 后维护源码行为，原 a8 两包不含修复，见[本批验收](../architecture/reviews/2026-10-29-receipt-and-close-observation.md)。

本教程的顺序与静态图使用 Local 默认执行。已有 Tool 节点、有界并行、动态规划、Team 与独立 Temporal 按对应指南显式装配，不能仅换一个数据适配器就切换执行后端。MCP HTTP、CLI 工具和沙箱也已有各自的接入范围，见[实现清单](implementation-status.md)；不把某一适配器的支持扩大为所有部署均可用。Provider SSE 不等于 Workflow 数据流编排，实际外部后端仍需按组合验证。

## 图工作流组件

Profile 的 components 可配置 `workflow_compiler`（adapter=`static`）、`workflow_interpreter`（adapter=`static`）和 `workflow_transforms`（adapter=`identity`），默认实现均接受空配置。自定义工厂显式注册同类组件，`workflow_transforms` 工厂返回名称到 NodeTransform 的映射。它们目前作用于 Graph 入口，旧 Agent／sequence 保留兼容执行路径；主动转成新图声明使用 `GraphWorkflowSpec.from_plan`。

异步执行节点通过 `workflow_executors` 组件选择注册表，图使用 `GraphNode(executor="name", input=..., config=...)`。默认 adapter=`identity` 只接受空工厂 config；替换工厂沿原 `ComponentRegistry.register`／`register_async` 返回 NodeExecutorRegistry。Registry 借用实际组件，客户端由应用关闭，或在创建时通过原 BuildContext.own／own_async 登记；异步 owned 客户端使用 abuild 与 aclose。完整 JSON／TOML 默认配置和同一离线业务工厂见[异步节点指南](managed-async-nodes.md)与[示例](../examples/managed_async_nodes.py)。

Local executor 声明纯转换为原 Tool v2／并行 v3 计划，沿原 Action、审批、预算与接收采纳执行；普通 ToolExecutor 不接管私有节点适配器。精确匹配计划／Manifest／注册的编译 ToolNode alias 可以运行及 from_plan 往返，Agent.tools 与 tool_set binding 不开放私有 alias。Local 串行、有界并行及嵌套图支持此组件。Temporal 当前源码通过自己的 Profile／Assembly 装配 Registry，沿原 Parent History 调度 Native 单 Tool 子 Run；无模型、无 LocalEngine，且保留 [stateless 组合限制与独立验收](temporal-managed-nodes.md)。

Local 计划只在首次接受命令时编译；恢复固定原计划、组件身份与 profile。Python 自定义组件、分支合并、串行边界与[静态 Workflow 教程](static-workflows.md)一致。Local 未被图使用的变换／executor 注册不进入其执行 Manifest；已启用的 profile 声明仍须完整保留。Temporal 节点发布固定全部注册，恢复必须保留其原发布与 Worker，不沿用 Local 的按图选取规则。

有界并行图可配置 `workflow_scheduler`，默认 adapter=`static-ready`，接受空配置。显式工厂返回纯同步 WorkflowScheduler；身份只加入 v3 图 Manifest，见[并行指南](parallel-workflows.md)。

## dev15 planner and backend boundaries

The local default registry includes dag-rule and dag-model planners, and load_spec accepts nested member declarations. Existing profiles and sync/async builder lifecycle remain compatible. Use [DAG/nesting](dynamic-dag.md) for options and finite limits. Message brokers, A2A service authentication and Temporal worker queues are explicitly composed through SDK ports; they are not catalog modes or automatic replacements for local execution. See [handoff](remote-handoff.md) and [Temporal](temporal-execution.md).

## dev17 explicit composition release

Temporal distributed Graph/Team/Dynamic/nesting, registered RAG, execution limits and its installed starter use [explicit worker registries](temporal-composition.md). RuntimeBuilder profiles remain local factories; choosing a PostgreSQL data adapter does not replace execution authority.
