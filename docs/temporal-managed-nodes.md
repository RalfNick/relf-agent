# Temporal 受管理异步 Workflow 节点

**工具结果发布。** 受管理节点可随 Registry 固定 `output_policy`。原节点 History 与效果日志采纳完整回执，图绑定和父级验证消费发布值。节点注册 Schema 校验原结果，图节点 Schema 校验发布值。[接入](managed-async-nodes.md#发布给后继节点的结果)

## 直接运行普通工具节点

同一份 `GraphNode(tool="inspect_stock")` 和 `ToolRegistry` 可以交给 Local 或 Temporal。Temporal 宿主用 `enable_workflow_tools=True` 启用普通 Tool 节点。纯工具图可使用空模型注册，混合图中的 Agent 继续配置自己的 Provider。

```python
from relf_agent import GraphNode, GraphWorkflowSpec, TemporalRuntime, ToolRegistry, ValueRef

tools = ToolRegistry()

@tools.tool(effect="read_only", requires_approval=True)
async def inspect_stock(count: int = 2):
    return {"count": count}

flow = GraphWorkflowSpec(
    "stock",
    [GraphNode("inspect", tool="inspect_stock")],
    output=ValueRef("inspect"),
)
runtime = TemporalRuntime(providers={}, tools=tools, enable_workflow_tools=True)
```

Worker 和客户端沿原方式选择 `runtime.orchestration_release`，通过原 `submit(flow, ...)` 提交。Profile 在 `components.tools` 选择原工具工厂，并在 `execution` 中设置 `enable_workflow_tools = true`。启用后的能力查询返回 `workflow_direct_tools`。

Temporal 在原图子 Run 里解析默认参数、校验 Schema、运行入参规则，随后才生成审批。实际执行继续走原宿主授权、ToolExecutor、预算与回执机制。写工具使用原持久 EffectJournal。节点输出沿 `ToolRegistry.project_output()` 发布，子 Run 的原 Action 保存完整回执。纯工具节点的父级完成规则使用 `require_consumed=False`，因为它没有模型消费步骤。

普通静态图和 Team 的嵌套图已在本机验证审批、取消和未知效果核验。[基础验收](../architecture/reviews/2026-12-02-direct-graph-tools.md)

### 在 Session 中运行普通工具

沿用原 `ToolRegistry` 和图定义，宿主开启 `enable_workflow_tools`、`enable_sessions` 和 `enable_workflow_node_sessions`。Profile 对应设置如下。

```toml
[profiles.execution]
enable_workflow_tools = true
enable_sessions = true
enable_workflow_node_sessions = true
```

使用 `Runtime.open_session(flow, ...)` 后，提交和审批沿用原 Turn、Action 和命令回执。工具子 Run 只读取图绑定的业务参数。会话发布根 Run 的结果，输出策略隐藏的字段保存在具备权限的原 Action 和效果日志中。切换 Worker 时，可用原 SessionRef 重新连接，重复提交原命令取得同一个 Turn。

需要外置会话存储时，继续使用已有 Session 树和保存配置；工具仍由原工具工厂提供。使用公共部署准入时，会话组合选中 `deployment_sessions=True`，独立 Run 组合选中 `enable_deployment_workflow_nodes=True`，并传入相应的公共准入策略。根额度由原部署 Registry 持有，在终态和所需效果证据结算后退还。[组合验收](../architecture/reviews/2026-12-02-direct-tool-sessions.md)

## 当前组合澄清：2026-11-10

开发源码 `3965925` 已在原无会话 executor 图／Team／Dynamic 子集中提供[有限列表分发和普通汇总成员](fan-out-workflows.md)，以及原 revision 驱动的[有界执行与检查](bounded-loop-workflows.md)，各自具有所选真实 Service 和恢复证据。它们复用原父子 Run；没有把静态 DAG 改成带环图，也没有引入共享可变状态 reducer。原包、推荐组合与当前源码分别固定，见[当前交付](current-delivery.md)。

下方原节点批次的“循环、reducer 未扩展”按其当时范围保留，当前应区分上述有限策略与仍未提供的通用带环图／共享状态合并。Session／Turn、Coding、部署准入及 parent completion 等限制继续按所选节点组合生效；不能从一个默认策略推导更多组合已交付。

2026-11-05 维护源码增加 `TemporalRuntime(workflow_executors=...)` 与 `GraphNode(executor=...)`。它复用 [Local 节点](managed-async-nodes.md)的 `NodeExecutorRegistry`、完整 JSON 输入、独立 config 和原 `InvocationContext`。源码和准确隔离 wheel 各13项真实 Temporal Service 恢复测试、各690项受影响离线回归已通过；原完整轮15479通过／1项旧夹具失败／908条件跳过，该夹具修复后源码／安装各8项通过，范围及证据见[本批验收](../architecture/reviews/2026-11-05-temporal-managed-nodes.md)。原 a8、推荐组合和此前节点验证包不包含本能力；准确制品和验收范围以[当前交付](current-delivery.md)为准。

2026-11-09 容量背压／关闭诊断的准确候选 `0.1.0a8+capacity.c5a29d8fa601a9ec` 已通过源码／目录外安装各46模块884项、真实Service同5个ID各5项，以及运行依赖16条、sdist重建464产品一致与所选元数据兼容检查；完整源码回归15685通过／913条件跳过、零失败／错误，共16598项，本轮有限维护已验收；913跳过中的本次5个Service用例仍以独立实际运行成绩解释。原容量失败、原型冷重放失败及阶段修复分别保留，见[本轮验收](../architecture/reviews/2026-11-09-temporal-capacity-close.md)。原 History 权威和恢复身份保持，本轮不扩展未支持的 Session／Coding 等组合；关闭只读呈现与原实例重试见[诊断指南](close-diagnostics.md)。

## 支持范围

| 组合 | 当前源码范围 |
| --- | --- |
| 静态图 | 串行依赖与显式有界并行的 executor 节点。普通 Tool 节点可按本页选项启用 |
| 混合图 | 显式 Agent 节点与 executor 节点；Agent 仍需原 Provider |
| 嵌套 | 原 Team／Dynamic 中的上述图，沿原成员与子 Run 调度 |
| Session | 显式启用的普通或部署准入 History Session，可运行静态图及 Team／动态 Workflow 内的嵌套图 |
| 数据 | 有限 JSON；注册的 input/config Schema 与两级结果 Schema |
| 配置 | SDK Registry 与 `TemporalProfile`／JSON／TOML 的 `workflow_executors` 工厂 |
| 效果 | 原审批、额度预留、未知效果核验、回执 ACK 与真实执行结束证据 |

节点组合当前覆盖普通执行、公共部署准入和下文所列 History Session。也可结合显式启用的外置 Session 树。混合图的 Agent 还可显式选择跨轮原生模型历史。Team 和动态 Workflow 可以校验成员图的 executor 回执。Coding composition 仍需独立支持。

开发分支使用现有 executor 节点实现了[有界游标记录流](record-streams.md)，支持页内逐记录执行和页间背压。持续推送和跨 Run 消费者协议仍待建设。输入、config 和输出的 Schema 保留 Temporal 原有的 `#` 引用子集。[Schema 指南](schema-validation.md)

## 让父流程验证节点回执

为 Team 或动态 Workflow 的根定义选中 `completion_policy`。成员图继续用
`GraphNode(executor=...)` 和原节点注册。宿主使用原 `parent_completion_policies`
注册验证器，规则通过成员路径、节点注册名、原输入与结果绑定查验回执。
Temporal 保留实际 executor 子 Run、Action ID 和效果键，Local 提供同一逻辑成员
路径。只使用 executor 的规则显式设置 `require_consumed=False`。
[SDK 示例](parent-completion.md#校验自定义节点回执)

父流程在原子 Run 结算并确认执行已结束后冻结证据。验证拒绝时，Session 不发布
该轮结果。恢复仍从原审批与回执继续，验证策略可以审核原数据。
[本批验收](../architecture/reviews/2026-12-02-node-parent-completion.md)

纯验证规则通过后，还可[调用注册的只读复核执行器](parent-completion.md#用只读执行器复核父级结果)。
复核节点在原验证子 Run 内接受审批、使用独立预算，并可在 Worker 更换后恢复原 Action。

静态图可以将已注册的人工问题直接声明为 Tool 节点。启用
`enable_workflow_tools=True` 并为问题工具注册 `workflow_node=True` 后，Worker 只运行原
参数校验与授权；原子 Run History 保存问题与回答。 [声明和续接](user-input.md#在静态图中直接等待人工输入)

## 在部署准入下运行节点

开发源码的 `enable_deployment_workflow_nodes=True` 可与公共
`DeploymentAdmissionPolicy` 和 `NodeExecutorRegistry` 一起使用。静态图以及 Team
或动态 Workflow 中的嵌套图沿用原提交入口。嵌套节点共享原根 Run 的部署额度。

使用 Profile 时，保留原 `workflow_executors` 工厂，并加入以下执行配置。宿主仍须
传入公共准入策略，或者通过 Profile 配置相应工厂。

```toml
[profiles.execution]
enable_deployment_workflow_nodes = true
```

审批和效果核验通过原子 Run 办理。Worker 重启后使用同一 Release、队列和 Scope
重连。业务写已发生但效果回执确认延迟时，原根名额继续保留。恢复依赖后，可对
原子 Run 执行 `drive` 重试回执确认。History Session 使用下节的配置。

[本批验收](../architecture/reviews/2026-12-02-deployment-workflow-nodes.md)

## 在 History Session 中运行节点

保留已声明的 `workflow_executors` 工厂，在 Profile 或 SDK 选择以下选项。配置生效后，
可用 `Runtime.open_session()` 打开静态图或包含它的 Team／动态 Workflow。部署准入型
Session 在同一配置加入 `deployment_sessions = true`，并装配
`DeploymentAdmissionPolicy`，使用原部署 Session 的根额度与退休证据。

```toml
[profiles.execution]
enable_sessions = true
enable_workflow_node_sessions = true
```

通过 Turn 的 `pending()` 查找原节点审批。Worker 重启后使用原 Release 恢复。节点
沿原子 Run 执行，只接收图传入的 input 与 config。Session 在原树结算后发布成功的
输入与输出，并把它们带入后续 Turn。失败或取消轮次继续留有执行记录。

[本批验收](../architecture/reviews/2026-12-02-workflow-node-sessions.md) · [并行复验](../architecture/reviews/2026-12-02-workflow-node-session-concurrency.md)

## 在外置 Session 树中运行节点

在配置了 `session_store` 和 `workflow_executors` 的 Profile 上启用节点 Session、
根与成员会话树及原保存协议。SDK 装配使用 `session_topology=CompositeSessionTopology()`
替代 Profile 的 `composite_sessions` 选择，其他三项沿用。

```toml
[profiles.execution]
enable_sessions = true
enable_workflow_node_sessions = true
composite_sessions = true
session_writes = true
```

混合图通过声明的依赖和输入映射把节点结果交给 Agent。原根 Run 保存轮次结果，
Agent 成员沿各自的私有地址保存对话。executor 只接收声明的 input、config 和
原调用上下文，通过原子 Run 的证据参与结算。部署准入型 Session 另需选择
`deployment_sessions = true` 和原准入策略。

[本批验收](../architecture/reviews/2026-12-02-workflow-node-external-sessions.md)

## 在混合图中续接原生模型历史

为节点 Session 选择支持原生续接的模型组件，并配置完整会话历史。SDK 对应
`model_continuation=True` 和 `model_history=CompleteModelHistory(scope="session")`。
外置 Session 与部署准入可继续使用各自的原选项。

```toml
[profiles.execution]
enable_sessions = true
enable_workflow_node_sessions = true
model_continuation = true

[profiles.components.model_history]
adapter = "complete"

[profiles.components.model_history.config]
scope = "session"
```

Agent 按原声明路径读取已发布的模型、签名和工具结果。executor 通过原审批及
效果回执参与结算，它接收图显式绑定的 input 和 config。取消的根轮次仍保留原
物理候选及回执，后续轮次按成功发布的记录装配模型输入。[原生历史配置](model-history.md) · [本批验收](../architecture/reviews/2026-12-02-workflow-node-native-sessions.md)

## 先运行无模型示例

[temporal_managed_nodes.py](../examples/temporal_managed_nodes.py) 使用原 `TemporalRuntimeBuilder`、默认 identity 节点与两个串行 GraphNode。它不调用模型或业务 API，但需要宿主事先安装包含本批实现的 SDK／Temporal 可选依赖，并明确提供 Temporal Service；脚本不会安装组件或启动服务。

```sh
python examples/temporal_managed_nodes.py \
  --address localhost:7233 \
  --task-queue relf-example-nodes \
  --command-id identity-001 \
  --input-json '[1, null, {"message": "完整 JSON"}]'
```

示例声明两个 cost=1 的只读 identity 节点，预算为2；成功时结果仍是完整输入，输出含 run_id、原提交回执和预算诊断。它不需要 Provider 或 EffectJournal。相同 command_id、定义、输入和预算找回原回执；新任务使用新 command_id，恢复时保留原 Profile、Scope、namespace、队列与注册代码。

示例的 `drive(..., wait_seconds=30)` 是一次进度等待；等待结束不等于取消业务 Run，也不改变工具、审批或业务期限。若仍未完成，应观察原 run_id 并按原发布继续驱动。不要改输入或换队列绕过原记录。

## 注册和装配

业务节点仍是普通结构化异步组件，无需继承框架类：

```python
from relf_agent import NodeExecutorRegistry, NodeExecutorSpec, TemporalRuntime, ToolRegistry

nodes = NodeExecutorRegistry()
nodes.register(
    NodeExecutorSpec(
        "lookup", "Read application data", effect="read_only", version="1", cost=1,
    ),
    my_async_component,  # async execute(input, config, context)，明确提供 identity
)
runtime = TemporalRuntime(providers={}, tools=ToolRegistry(), workflow_executors=nodes)
# 原 build_temporal_worker(..., runtime=runtime) 注册 Worker；图使用原 orchestration_release。
```

组件端口、identity、异步入口及借用客户端规则与[Local 节点指南](managed-async-nodes.md#sdk-注册与完整-json)相同。注册表借用组件；配置工厂通过原 `BuildContext.own/own_async` 明确登记 owned 客户端，Registry 不自行关闭客户端。普通 ToolExecutor 继续处理普通工具，私有节点使用固定注册适配器。

默认配置可放在原 Temporal Catalog 的 Profile 中；`kind="temporal-profiles"` 和 `schema_version=1` 沿用[既有装配契约](temporal-profiles.md)：

```toml
kind = "temporal-profiles"
schema_version = 1
[default]
name = "nodes"
version = "1"
[[profiles]]
name = "nodes"
version = "1"
providers = {}
[profiles.components.workflow_executors]
adapter = "identity"
[profiles.components.workflow_executors.config]
```

JSON 使用同一结构。identity 工厂只接受空 config；自定义同步／异步工厂通过原 `ComponentRegistry.register/register_async` 返回 `NodeExecutorRegistry`，并使用 `TemporalRuntimeBuilder.abuild`。`providers={}` 仅在显式配置节点注册表时允许；混合图中每个 Agent 仍须解析有效 Provider。相同发布固定全部节点注册身份，不仅是某个图当前选中的注册。

业务写节点必须提供原耐久 EffectJournal；`requires_approval=True` 复用原 Action 审批，不能通过将写标为只读规避 Journal。宿主执行策略的 allowed_tools 同样约束内部节点 alias，注册本身不授予权限。

## History、预算和恢复

原 Parent History 负责依赖、并行额度、子 Run 身份和结果采纳。每个 executor 节点降低为原 Native Run Workflow 中的一项私有 ToolAction，不构造虚假 Agent／Provider，不调用模型，不在 Activity 内运行 LocalEngine，也不增加 Workflow／Activity 名称或第三套状态机。

节点发布显式带 `workflow_node_protocol=1`、全部 `workflow_nodes` 注册及对应私有 Tool Manifest。内部 `__relf_node__:<name>` 不进入公共 ToolRegistry 或 Agent 工具集合；只有原父发布、Scope、原 Parent Workflow epoch、子 Run、完整参数和已固定注册匹配时才派发。未启用节点的发布保留原协议路径；不能手工拼造私有子请求代替公共 GraphNode。

Parent 使用原子 Run 额度托管，按所选节点真实 cost 预留，支持 cost=0、1 或大于8；普通 Agent 子额度仍遵循原规则。节点只消耗原 Tool 额度，不收模型决策额度。预算不足在 execute 前拒绝，不创建独立预算账本；未知效果保持原额度与工作责任。

2026-11-09 本轮修复前已复现一项容量限制：默认节点 ToolExecutionOwner 为16槽，已被实际调用占用时，额外的未启动调用返回 `code=memory_backend_error`、`handler_not_started=true` 并使子 Run 失败。当时没有自动容量等待／恢复协议；节点扩展检查没有修改它。该原失败记录保留，不能用新实现的有限定向成绩改写原包结果。图的 max_concurrency 是调度上限，不保证单 Worker 或多个 Run 的执行槽可用；显式增加 owner 上限只移动阈值，不能替代跨 Run 背压。

### 本轮容量背压（有限验收完成）

维护源码仅为新的默认 `NodeCapacityOwner` 启用容量背压，身份显式固定为 `kind=workflow-node-capacity-owner`、`behavior_version=workflow-node-capacity-1`；实际工具槽仍为16，通知上限仍为256。仅当槽满且尚未取得原 History claim 时，Worker 才返回专用未启动证明，由原 Native History 保存拒绝 ordinal 并安排有界 timer。它继续使用同一 Action、attempt、effect key 和原预算，不建立本地执行队列或另一套重试权威。

容量等待最多接纳64次明确拒绝，timer 从0.1秒指数增加至1秒，并共同受原 `activity_timeout * 2 + 5` 的 `schedule_to_close` 上限约束；每次 Activity 不超过原超时或原期限剩余时间。等待不是新的无限业务期限。timer 等待中的取消保留原零消费 fence，不创建新的工具尝试或效果身份，也不代替其他实际处理器的停止证明。

重复调用、owner 已关闭、已取得 claim 的未知结果及非容量错误不进入此分支。旧节点发布、显式旧 owner、Sandbox 等继续沿原路径；不能根据缺失进度、任意 `handler_not_started` 字段或未知结果自行重执行业务。本轮不承诺跨宿主公平队列或新的全局容量能力，准确恢复和安装范围见[本轮验收](../architecture/reviews/2026-11-09-temporal-capacity-close.md)。

容量等待使用单独的原 `workflow.sleep` Task，并以无 timeout 的 `wait_condition` 等待该 timer 实际完成或原 Run 终态。Drive／query 只观察原等待，不重开 timer，也不以查询激活时更新的时钟代替完成证据。新容量 executor 的 ACK Activity ID 取原 Action 内持久 `ack_ordinal`，不依赖 `len(event_log)`；旧节点和普通分支不外推本规则。

最终源码／准确安装的同5个Service ID均通过，覆盖单图17节点、两Run共享16＋1槽、History Worker冷重启、等待取消以及延后ACK的关闭重试。History Worker冷重启保留独立Activity Worker和实际handler，不是物理执行Worker全冷恢复；原Activity10秒、Worker ready20秒、就绪30秒及用例120秒门槛保持。原型首轮4/5及后续ACK ID5／6分歧的失败History保持，不提供对这些未发行坏History的透明迁移；最终结果与准确包范围分别登记。

执行沿原 dispatch intent、效果观察／回执、History 采纳与 ACK 推进。已确认结果还需真实 handler 停止、ACK（含延后 ACK）排空，节点才能完成。ACK 失败应修复原 Journal／Worker 路径后驱动原 Run，不能重新 execute。`queryable_write` 需要原 reconcile 证据；`unqueryable_write` 的未知效果保留人工核验，框架不能替代下游幂等性。

注册的 output_schema 与 GraphNode.output_schema 都验收；合法的 null、false、0、空字符串和数组不被 Agent 的非空回答规则拒绝。输出 Schema 不符时保留已确认的业务回执、效果与消耗，再使节点失败；不能用重新执行写操作修复结果。`EffectObservation(None)` 是确认 JSON null，reconcile 直接返回 None 则表示没有可采纳证据。

取消阻止后继调度，不能证明已发请求或 handler 结束。关闭仍沿原 Worker／Runtime／Assembly 排空与 owned/borrowed 顺序；取消关闭等待或收到 `CloseIncomplete` 后保留原实例和客户端，实际工作结束后重试 `aclose`。不要提前销毁 Journal 或业务客户端，也不要把终态快照当作所有关闭义务已经完成。

## 版本与待验收项

恢复必须保留原组件版本、Profile、namespace、队列和实际可处理原发布的 Worker。原节点未启用发布不增加节点字段；这不等于所有旧 History 都能用新 Worker 透明回放。尤其所选 Coding composition 固定 `_pure_sources` 实现指纹，本批共享纯规则变化会改变它；旧 Coding 任务须使用原包／匹配 Worker，不降低原指纹检查。

本轮容量维护改变新的默认节点发布身份，以及所选 Coding／部署的实现指纹；旧任务仍须使用原包和匹配 Worker。不自动迁移旧 History，也不将新候选的恢复成绩授予旧包或任意旧发布。

源码和准确隔离 wheel 已独立覆盖所选串并行／混合／嵌套、审批重启、未知效果、回执恢复及取消后真实停止与关闭重试，13项全部实际运行，无条件跳过。写提交后崩溃而缺少实际结束证明的用例，验收的是保留未知义务并阻止重写，并非业务成功。延后 ACK 的特定失败回路另有确定性状态测试；完整轮的唯一旧夹具缺项已定向修复，原模块源码／安装各8项通过；原15479通过／1失败／908跳过保留，没有再次全库运行。准确包为 `0.1.0a8+tnodes.3675891f64d0664f`，包内文档保留构建快照，最终支持范围和勘误以本页及验收记录为准。这些不授予真实模型质量、更多平台或公开发行资格。
