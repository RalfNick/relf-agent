# Dynamic DAG and nested orchestration

独立根动态 Workflow 可通过 `DynamicWorkflowSpec.image_members` 固定图片接收者。见[提交图片与 Temporal 配置](vision-inputs.md#在动态-workflow-中指定读图成员)。

重连后可用 `AgentRun.workflow_progress()` 查看当前已采纳的 DAG 修订、节点状态及原始子 Run。读取方式与静态图相同。[进度视图](static-workflows.md#重连后查看图节点进度)

## 动态 DAG 的共享状态

共享字段允许在声明后显式重置，后续更新继续使用原 reducer。[字段重置](static-workflows.md#显式重置共享状态字段)

开发源码中的 Local 和 Temporal 都可在 `DynamicWorkflowSpec(state=...)` 固定 [GraphState](static-workflows.md#共享状态与字段合并)。初始值、字段合并规则和 JSON Schema 由宿主声明。Planner 在 `request.constraints["graph_state"]` 中读取声明，通过 `writes_state=True` 指定更新节点，通过 `ValueRef("$state")` 或字段路径读取依赖祖先的更新。 消息或可编辑记录可选择 [按 ID 合并](static-workflows.md#按-id-合并记录)。

```python
from relf_agent import AgentSpec, DAGNode, DAGProposal, DynamicWorkflowSpec, GraphState, ValueRef


class EvidencePlanner:
    identity = {"kind": "evidence-planner", "version": "1"}

    async def plan(self, request, caller):
        return DAGProposal([
            DAGNode("collect", "collector", writes_state=True),
            DAGNode("check", "reviewer", depends_on=("collect",), input=ValueRef("$state")),
        ], output=ValueRef("check"))


spec = DynamicWorkflowSpec(
    "evidence",
    {
        "collector": AgentSpec("collector", 'Return an object {"evidence": [...]}.'),
        "reviewer": AgentSpec("reviewer", "Review the confirmed evidence."),
    },
    planner="evidence",
    plan_mode="dag",
    state=GraphState(initial={"evidence": []}, reducers={"evidence": "append"}),
)
```

向执行宿主传入 `planners={"evidence": EvidencePlanner()}` 即可使用。要让模型提出状态节点，显式注册 `ModelDAGPlanner(state_updates=True)`，或通过 Profile 的 `dag-model` 工厂设置 `config.state_updates = true`。宿主按原定义验收提案，写入声明仍由实际子 Run 的已确认结果触发。省略 `DAGProposal.output` 时，默认完成策略返回本轮合并后的状态。

CAS 补丁在执行阶段保留已派发和已完成节点的状态与原输入，也保留已派发写入节点的相对顺序。允许替换待调度节点和修改输出绑定。进入验证阶段后，当前输出绑定随验证候选固定。需要重新规划时，新一轮从声明的初始值开始，先前已经完成的结果仍在 `PlanningRequest.results`。要在新一轮使用旧结果，Planner 可以显式把所需值绑定到新节点输入。

## 在动态 DAG 中使用 Python reducer

宿主把归并函数注册为受管理节点，再用 `state_reducer_member()` 加入动态
Workflow 的固定成员表。Planner 通过 `state_reducer_dag_node()` 选择该成员
以及读取顺序。父 DAG 提供原共享状态，归并的子 Run 返回已采纳的字段补丁。
[节点注册与生命周期](static-workflows.md#注册-python-reducer-节点)

```python
from relf_agent import (
    AgentSpec, DAGNode, DAGProposal, DynamicWorkflowSpec, GraphState,
    NodeExecutorRegistry, ValueRef, register_state_reducer,
    state_reducer_dag_node, state_reducer_member,
)


def fold_score(current, incoming):
    return 2 * current + incoming


nodes = NodeExecutorRegistry()
register_state_reducer(nodes, fold_score, name="fold-score", field="score")
flow = DynamicWorkflowSpec(
    "score",
    {
        "collect": AgentSpec("collect", "Return an object with an integer score."),
        "combine": state_reducer_member(executor="fold-score", field="score"),
    },
    planner="scoring",
    plan_mode="dag",
    state=GraphState({"score": "replace"}, {"score": 2}, overwrite_fields=("score",)),
)
proposal = DAGProposal(
    [
        DAGNode("first", "collect", input=ValueRef(path=("first",))),
        DAGNode("second", "collect", input=ValueRef(path=("second",))),
        state_reducer_dag_node(
            "final-score", member="combine", field="score", sources=("first", "second"),
        ),
    ],
    output=ValueRef("$state"),
)
```

执行宿主以 `workflow_executors=nodes` 装配，并在注册的 `scoring` Planner 中
返回 `proposal`。所选来源分别返回 `{"score": 3}` 和 `{"score": 2}` 时，
最终状态是 `{"score": 16}`。使用模型 Planner 生成同类 JSON 时，启用
`ModelDAGPlanner(state_updates=True, array_bindings=True)`，并把所需成员的
绑定格式放进任务说明。接纳阶段对两种 Planner 使用相同的字段和依赖校验。

宿主声明要归并的字段、初始值和覆盖许可。节点当前值必须绑定到原 `$state`
字段，更新列表必须匹配依赖顺序。节点派发后，CAS 修订保留原输入与顺序。
带版本标记的成员应由支持它的 SDK 和 Worker 接收。
[验收](../architecture/reviews/2026-12-03-dag-state-reducer.md)

## 默认完成结果与修订

Local 和新 Temporal 执行的默认 `CompleteVerifier` 使用原 DAG 的完成结果。
`DAGProposal.output` 可引用任意已采纳节点，也可以组装对象、列表或返回显式
`Literal(None)`。省略 `output` 时，普通 DAG 返回按节点 ID 汇总的已完成结果，
启用共享状态时返回合并后的状态。输出 Schema 按最终绑定校验。

进入完成验证后，原输出和已派发节点随验证候选固定。CAS 修订仍可在执行阶段
更新待调度节点或输出。自定义 Verifier 继续采纳其声明的业务判定。
Temporal 通过新的 History 标记区分完成结果的采纳方式，已归档执行
保留原完成事实。固定发布的 Coding Worker 继续按其原发布匹配。
[复现与验收](../architecture/reviews/2026-12-02-temporal-dag-result-binding.md)

## 动态 DAG 的成功数门槛

开发源码中的 Local 和 Temporal 共用静态图的成功数门槛。例如下面的 `summarize` 在任一来源的结果被执行器确认并释放容量后就可以启动。`$join` 提供按节点 ID 索引的获选结果。

```python
from relf_agent import DAGNode, DAGProposal, ValueRef

proposal = DAGProposal(
    [
        DAGNode("primary", "read_primary"),
        DAGNode("secondary", "read_secondary"),
        DAGNode(
            "summarize",
            "writer",
            depends_on=("primary", "secondary"),
            min_successes=1,
            input=ValueRef("$join"),
        ),
    ],
    output=ValueRef("summarize"),
)
```

- 在 `DynamicWorkflowSpec(plan_mode="dag", max_concurrency=2, ...)` 中注册上述成员。执行器采用提案时检查实际并发上限，并校验所有备选成员声明的工具为只读，包括嵌套定义中的 Tool 和受管理 executor。模型可通过 `ModelDAGPlanner(success_quorum=True)` 或 Profile `dag-model` 工厂的 `config.success_quorum = true` 显式启用该字段。
- 结果按执行器首次持久采纳的顺序选取。同一轮 Local 观察发现多个同时就绪结果时，按提案声明顺序采纳。汇总节点派发时固定 `joined` 和输入，后到结果不会改变这次选择。合并共享状态时，汇总节点的依赖视图也沿这组获选分支读取。
- 已确认的模型、验证或验收拒绝类子 Run 失败可以由其他分支补足。达不到门槛时整个 DAG 失败。满足门槛后，已经启动的其他分支继续执行。未知效果继续保留核验和预算义务，父 Run 等待这些原子 Run 结算后才完成。
- CAS 补丁可以修改待派发节点和最终输出绑定，且需保留已派发节点的定义、备选资格和原选取证据。切换门槛模式需要重新规划一轮。启用门槛后，默认 `CompleteVerifier` 在两种后端都采用 DAG 的最终输出绑定。

本地验收覆盖 SQLite 重开、Temporal Worker 切换、重复审批、取消、只读预检和原获选结果恢复。源码定向回归 224 项通过，8 项因所需服务未配置而跳过。隔离 wheel 定向回归 73 项通过。同一批 3 份旧 DAG History 在 Temporal Python SDK 1.35.0 和 1.37.0 上均回放通过。验收范围为开发分支及诊断 wheel。

## 动态 DAG 的失败分支

自定义 Planner 可在 `DAGProposal` 中声明 `DAGNode(on_failure_of=...)`。例如以下
提案让备用成员仅在主节点发生已确认失败时执行。源成员及嵌套成员声明的工具
须为只读，备用成员继续沿自己的权限、预算和效果分类运行。

```python
from relf_agent import DAGNode, DAGProposal, InputMap, ValueRef

proposal = DAGProposal(
    [
        DAGNode("primary", "read_primary"),
        DAGNode(
            "fallback",
            "read_backup",
            depends_on=("primary",),
            on_failure_of="primary",
            input=InputMap({"task": ValueRef(), "failure": ValueRef("$failure")}),
        ),
    ],
)
```

在 `DynamicWorkflowSpec(plan_mode="dag")` 中注册这两个成员。模型规划器需要
显式启用 `ModelDAGPlanner(failure_routes=True)`。Profile 在 `components.planners`
中使用同一选项。

```json
{
  "adapter": "dag-model",
  "config": {"failure_routes": true}
}
```

`$failure` 提供原节点的 `node_id` 和 `code`。它可用于备用节点的输入和
`BranchCondition` 或可嵌套的 [`BranchGroup`](static-workflows.md#组合分支条件)。
`ModelDAGPlanner(compound_conditions=True)` 将组合条件加入规划指令和输出 Schema，Profile 的 `dag-model.config.compound_conditions` 提供同一选项。子 Run 已结算但结果不符合该 DAG 节点的 `output_schema`
时，父 DAG 记录 `validation_error` 并继续选择备用节点。原子 Run 的完整回执
保留供诊断。未知结果继续由原 Run 等待核验。

规则 Planner 可在 `DAGNode.when` 使用[数值条件](static-workflows.md#按数值阈值选择分支)。
模型 Planner 可显式设置 `comparison_conditions=True`，在提示和 Schema 提供
有限数字及引用的比较格式。Profile 对应 `dag-model.config.comparison_conditions`。
需要在同一个条件树里使用 `all` 或 `any` 时，也启用 `compound_conditions`。

规则 Planner 也可以在 `DAGNode.when` [判断是否命中名单](static-workflows.md#按名单选择分支)。
为模型 Planner 设置 `membership_conditions=True` 后，提示和输出 Schema
会描述名单条件。Profile 对应 `dag-model.config.membership_conditions`。

用于 `min_successes` 的只读分支也在完成结算后校验节点输出。违反 Schema 的分支
不会进入规划结果或 `$join`。如果剩余分支无法达到成功数门槛，原父 Run 以
`validation_error` 结束。[回归与兼容](../architecture/reviews/2026-12-02-routed-node-output.md)

CAS 修订可替换待派发节点和输出绑定，保留已派发节点的定义与失败来源资格。
启用或退出失败路由模式需要通过 Planner 进入新的规划轮次。SQLite 重开和
Temporal Worker 替换后，恢复原规划结果、修订回执与备用节点审批。

## 动态 DAG 的写入补偿

在 `DAGNode` 上用 `compensates` 绑定原写入，用 `on_failure_of` 绑定另一个
直接依赖的只读失败。原写入成员与补偿成员各使用只含一个直接写入节点的
`GraphWorkflowSpec`。例如，下面的提案把已确认的预留回执交给释放库存成员。

```python
from relf_agent import DAGNode, DAGProposal, GraphNode, GraphWorkflowSpec, InputMap, ValueRef


def write_member(name):
    return GraphWorkflowSpec(
        name, [GraphNode("write", executor=name)], output=ValueRef("write")
    )


reserve = write_member("reserve_inventory")
release = write_member("release_inventory")

proposal = DAGProposal(
    [
        DAGNode("reserve", "reserve"),
        DAGNode("verify", "verify", depends_on=("reserve",), input=ValueRef("reserve")),
        DAGNode(
            "release",
            "release",
            depends_on=("reserve", "verify"),
            on_failure_of="verify",
            compensates="reserve",
            input=InputMap({"original": ValueRef("$effect")}),
        ),
    ],
)
```

将 `reserve`、`release` 和只读核验成员 `verify` 注册到同一个
`DynamicWorkflowSpec`。在 `NodeExecutorRegistry` 中配置实际写入的业务实现，
并为补偿执行器开启审批。Local 的单节点成员也可使用直接 Tool。
自定义 Planner 可返回上述提案。模型规划需显式开启
`ModelDAGPlanner(compensation=True)`，Profile 对应 `dag-model` 的
`config.compensation = true`。

`$effect` 的 `node_id` 是动态 DAG 的原写入节点，`run_id` 和
`action_id` 则定位实际执行写入的 Run 与 Action。原写入丢失响应时，先沿该 Action
核验，确认结算才会派发补偿。运行中的修订仍可调整待派发节点和输出，但已派发的
写入来源资格固定，已派发的补偿保留所绑定的证据、Action 与审批。

## 有界执行与检查增量：2026-11-10

在 `085c0f5` 基线上，本批通过同一纯 `BoundedLoopPolicy` 显式实现 Planner／PlanVerifier 两个角色：执行已有成员，检查其已采纳结果，必要时沿原修订进入下一轮；到次数上限仍不满足则失败。每轮只提出一个无环 DAG，上一结果通过原 Literal 固定，不新增执行权威、绑定格式或共享 reducer。必须同时选择两个角色，默认 CompleteVerifier 不提供循环语义。

完整无模型应用、首用 SDK、JSON／TOML 及不透明结果身份边界见[有界执行指南](bounded-loop-workflows.md)。本批按所选有限范围完成验收，准确成绩见[本批记录](../architecture/reviews/2026-11-10-bounded-loop.md)；下方 Fan-Out 和 dev15 内容保留各自原快照。通用循环图、共享状态合并与流式数据流不由此交付，原图环检测、成员权限及恢复限额继续生效。

## 当前能力入口：2026-11-10

开发源码基线为已登记推送的 `aa77b90`。现有动态 DAG、嵌套成员和原父子 Run 协议继续使用；Local 通用受管理异步节点，以及 Temporal 所选无会话串并行／混合图和 Team／Dynamic 嵌套 executor 已有实现与分层证据，见[Local 节点](managed-async-nodes.md)、[Temporal 节点](temporal-managed-nodes.md)及[当前交付](current-delivery.md)。不能把下方 dev15 的 Temporal 拒绝范围当作当前源码总能力。

本批增加显式 `FanOutDAGPlanner`，将有限列表编译为原 DAG 的独立 Worker 和可选汇总成员；不新增调度权威或绑定格式。结果按输入索引的稳定 `map-0000` 等键收集，汇总节点计入原步骤／预算限制。完整无模型应用、SDK 与 JSON／TOML 入口见[有界分发指南](fan-out-workflows.md)，实际成绩见[本批验收](../architecture/reviews/2026-11-10-fan-out-planning.md)。本批按源码／准确安装及所选真实服务的有限范围完成验收，原推荐包不自动包含它。

循环、共享可变状态 reducer 和逐记录流式 Workflow 仍不由此提供；Session／Turn、Coding、部署准入等组合继续按各后端已有契约选用或拒绝。框架与其他项目的当前能力对照见[2026-11-10 复核](../architecture/reviews/2026-11-10-framework-alignment.md)。

## 历史说明：dev15

以下保留 dev15 原文及当时支持／升级边界；其中“current”“Temporal refuses”等表述只说明该历史批次，不覆盖上方当前实现与验收。

The default local SDK needs no broker or database service. `DynamicWorkflowSpec`
keeps its original flat mode; opt into `plan_mode="dag"` for dependency plans.
`RuleDAGPlanner` is the default in that mode. `ModelDAGPlanner` delegates a
tool-free native child Run through the same budget/step limits and Provider.

```python
from relf_agent import AgentSpec, DynamicWorkflowSpec, DAGNode, DAGProposal, ValueRef


class ResearchPlanner:
    identity = {"kind": "research-planner", "version": "1"}

    async def plan(self, request, caller):
        return DAGProposal(
            [
                DAGNode("read", "reader"),
                DAGNode("answer", "writer", depends_on=("read",), input=ValueRef("read")),
            ],
            output=ValueRef("answer"),
        )


spec = DynamicWorkflowSpec(
    "research",
    {
        "reader": AgentSpec("reader", "Read evidence"),
        "writer": AgentSpec("writer", "Answer from confirmed evidence"),
    },
    plan_mode="dag",
    planner="research",
    child_budget=4,
    max_concurrency=2,
)
# Inject planners={"research": ResearchPlanner()} into the original LocalEngine.
# engine.submit(spec, input, command_id=..., budget=8); await engine.drive(run_id)
```

`PlanningRequest.capabilities` carries the registered member definitions;
`constraints` carries remaining steps, revisions, concurrency and credit limits.
A plan names registered members only. Each node has a stable ID, explicit
dependencies, typed input binding, optional `BranchCondition` or `BranchGroup`, and output Schema.
References must target input or a dependency ancestor. Cycles, undeclared members,
invalid conditions and incompatible output Schemas fail before dependent dispatch.
`Literal`, `ValueRef`, `InputMap` and `InputList` use the same binding validation as static graphs.

Set `input_schema` on `DynamicWorkflowSpec` to validate the task at admission,
before a planner or member runs. The host definition owns this schema. A plan
revision leaves the admission schema fixed. See [Workflow input schemas](static-workflows.md#声明-workflow-输入-schema).

### Validate bound node input

`DAGNode(input_schema=...)` constrains the value passed to its registered member
after binding. If validation fails, that node has no child Run or reserved child
budget. A pending-node patch may change its schema while the node is pending.
The original schema stays fixed once that node has been dispatched or settled.

To expose this field to the managed model planner, select
`ModelDAGPlanner(node_input_schemas=True)` or set `node_input_schemas = true`
in the `dag-model` adapter's `config` table. The member's own input contract
still applies. See [node input schemas](static-workflows.md#校验节点绑定后的输入).
Custom planners can compose ordered arrays for node inputs and final results. See [array bindings](static-workflows.md#按指定顺序组装数组) and [ordered fan-out](fan-out-workflows.md#收集为有序数组).
Independent ready nodes run up to the parent limit; this is bounded batch execution,
not streaming dataflow. Approval/unknown-effect branches pause and remain inspectable.

### 模型规划中的有序数组

SDK 可注册 `ModelDAGPlanner(array_bindings=True)`。JSON／TOML Profile
使用 `dag-model` 工厂并在 `components.planners.config` 中设置
`array_bindings = true`。定义中的 `planner` 应指向该注册名。

启用后，默认指令和 Planner 的输出 Schema 支持
`{"kind": "array", "items": [...]}`。数组元素可嵌套引用、常量、对象和
数组。提案采纳时仍检查依赖来源与绑定上限，恢复时使用已采纳的计划找回
原有子 Run 和审批。显式数组输出沿 Local 与 Temporal 原完成契约发布，动态
任务自定义 verifier 时仍由该 verifier 作出裁决。

该设置进入 Planner 的发布身份，已接纳任务应使用匹配的组件和 Worker。
所选 Provider 对递归 Schema 的原生支持需要按具体连接验证。使用
`--array-bindings` 进行[提案评测](planning-evaluation.md#评测有序数组)。

The parent commits the received proposal before adopting a revision, fixes each
node's bound input with child creation, and saves completed results. Crash recovery
uses accepted evidence instead of regenerating the plan or duplicating children.
`PlanningConclusion("refused", reason)` or `("needs_input", reason)` stops safely
with a structured result. This is a completed planning conclusion, not an interactive
`send_input` continuation protocol.

## Pending-node patches

`LocalEngine.patch_plan(run_id, DAGProposal(...), expected_plan_revision=0,
command_id="patch-1")` performs scoped command deduplication and revision CAS.
Diagnostics expose `workflow.plan_revision`, proposal digests and revision records.
Only active accepted DAGs can change. Dispatched, completed and skipped node
definitions are frozen, including dependencies and bindings. Pending nodes may be
added, removed or replaced within finite remaining limits. Replaying the original
command returns its receipt; a changed request conflicts. A patch is explicit host
control, not an unrecorded mutation by a planner.

## 在动态 DAG 中接收人工回答并修订计划

使用 `GraphWorkflowSpec.from_node(node)` 把一个独立节点作为可调度的 DAG 成员。
成员直接返回节点结果，后续节点无需再从一层对象中取值。同一个成员也能注册到
Team。下面复用[静态图示例](user-input.md#在静态图中直接等待人工输入)的
`workflow` 和工具目录，并用默认规则 Planner 顺序连接两个成员。

```python
from relf_agent import (
    DAGNode,
    DAGProposal,
    DynamicWorkflowSpec,
    GraphNode,
    GraphWorkflowSpec,
    InputMap,
    RunRef,
    ValueRef,
)

spec = DynamicWorkflowSpec(
    "warehouse-routing",
    {
        "ask": GraphWorkflowSpec.from_node(workflow.nodes[0]),
        "route": GraphWorkflowSpec.from_node(
            GraphNode(
                "route",
                tool="route_shipment",
                input=InputMap({"warehouse": ValueRef()}),
            )
        ),
    },
    plan_mode="dag",
    child_budget=4,
)
run = await runtime.submit(spec, "Which warehouse?", command_id="order-1", budget=12)
waiting = await run.wait_for_control(wait_timeout=30)
(question,) = waiting.controls
revision = await run.plan_revision()

patch = DAGProposal(
    [
        DAGNode("step-0", "ask"),
        DAGNode("confirmed-route", "route", depends_on=("step-0",), input=ValueRef("step-0")),
    ],
    output=InputMap({"destination": ValueRef("confirmed-route", ("route",))}),
)
receipt = await run.patch_plan(
    patch, expected_plan_revision=revision.revision, command_id="edit-order-1"
)
owner = await runtime.aattach(RunRef.from_dict(question["ref"]))
await owner.send_input(
    question["pending_id"], question["target_digest"], "west", command_id="answer-order-1"
)
completed = await run.wait(wait_timeout=30, terminal_only=True)
```

`patch_plan` 对 Local 和 Temporal 使用同一个 SDK 入口。原执行权威按预期修订号
校验，已派发和已结算的节点继续使用原声明。过期修订或修改原问题节点会得到
`ValidationError`。成功时返回已有的 `CommandReceipt`；重连后用相同命令和
同一提案重试，可读取原回执。Temporal 使用原 Tool 注册和已启用的人工节点发布。
 [验收记录](../architecture/reviews/2026-12-03-dynamic-human-workflow.md)

远程操作端可通过已启用的 A2A 扩展读取修订，并使用原 Task 和命令 ID 提交同一提案。
[HTTP 入口](http-run-controls.md#inspect-and-patch-an-adopted-dynamic-dag)

## 查看已采纳的计划版本

通过原 `RunRef` 重连后可查询已采纳的动态 DAG 拓扑。省略版本号读取最新版本，指定版本号可比较某次补丁或重新规划前后的节点。

Local CLI 从原 SQLite 文件读取版本。命令可在审批等待期间或关闭原进程后使用。

```sh
relf --db runs.sqlite preview --run RUN_ID
relf --db runs.sqlite --format text preview --run RUN_ID --revision 1 --compare 0
relf --db runs.sqlite preview --run RUN_ID --revision 1 --compare 0 --mermaid > plan.mmd
```

`--revision` 选择目标版本，`--compare` 指定对比版本。JSON 和文本列出节点
增删及声明变更，也显示整个提案摘要是否变化。仅更换最终结果绑定时，
提案摘要会变化，节点仍可保持原样。Mermaid 绘制目标版本并标记新增和修改。
两份版本从同一 SQLite 快照读取，使用原 Run 的权限与保留窗口。

Local 或 Temporal SDK 可将已读取的拓扑传给同一渲染函数。

```python
from relf_agent import preview_mermaid, preview_plan_revision

handle = await runtime.aattach(saved_ref)
latest = await handle.plan_revision()
if latest is not None:
    previous = None
    if latest.revision > latest.oldest_available:
        previous = await handle.plan_revision(latest.revision - 1)
    report = preview_plan_revision(latest, previous=previous)
    print(preview_mermaid(report))
```

每个节点返回节点名、成员名、依赖和原声明的 SHA-256。计划摘要覆盖完整提案，包括结果绑定。任务输入、参数、Schema 和执行结果不进入这份拓扑视图。要查看当前节点状态和原子 Run，请用 `workflow_progress()`。

SDK 暴露最近 32 个已采纳版本。改写尝试被拒绝或原命令被重复提交时，历史版本号保持原值。当前 Run 尚无已采纳的 DAG 时，无参调用返回 `None`。显式读取不存在或已超出窗口的版本会抛出 `NotFound`，可通过最新记录的 `oldest_available` 获取可读范围。
CLI 对没有已采纳 DAG 的 Run 返回 `not_found`。

Local 从原 SQLite 事务读取，Temporal 由支持此查询的 Worker 从原 History 重建。查询复用原 Scope 和 Release，读取过程中不推进 Run。历史拓扑可用于排障和比对，历史节点重跑或分支执行需要独立的执行契约。 [验收记录](../architecture/reviews/2026-12-02-workflow-plan-revisions.md)

[CLI 版本预览和 SDK 对比验收](../architecture/reviews/2026-12-03-adopted-workflow-preview.md)

## 查看共享状态检查点

`AgentRun.plan_checkpoint(revision)` 读取动态 DAG 在补丁或重规划前的状态。省略版本号时读取当前计划，如果正在等待下一份计划，则返回最近保存的检查点。每个 Run 可读取最近八个已归档的检查点及当前版本。

```python
handle = await runtime.aattach(saved_ref)
checkpoint = await handle.plan_checkpoint(0)
print(checkpoint.source, checkpoint.progress.state_revision)
print(checkpoint.graph_state)
for node in checkpoint.progress.nodes:
    print(node.node_id, node.state, node.owner_run_id)
```

检查点记录当时由父 Run 采纳的节点状态、原子 Run 标识及已采纳输出的摘要。声明了 `GraphState` 时，使用该版已采纳的节点更新按原 reducer 生成共享状态。未声明时 `graph_state_status` 为 `undeclared`，部分状态被原 reducer 或状态校验拒绝时为 `invalid_projection`。当前视图的 `source` 为 `current`，归档检查点的来源为 `patch` 或 `replan`。

Local 将归档写入原事务。更早的 Local 计划如果在此功能上线前已被替换，查询会返回 `NotFound`。支持该操作的 Temporal Worker 可从原 History 重建检查点。两侧按原 Scope 和 Release 读取，适用于读取该 Run 业务数据的调用方。输出原文仍通过原 Run 获取。 [验收记录](../architecture/reviews/2026-12-02-workflow-plan-checkpoints.md)

## 从节点事件读取采纳检查点

观察到动态 DAG 的节点完成、跳过或被父流程采纳为失败时，可以用事件里的节点名及 `plan_revision` 查询当次提交的状态。

```python
handle = await runtime.aattach(saved_ref)
point = await handle.node_checkpoint("enrich", plan_revision=0)
print(point.based_on_revision, point.graph_state)
print(point.transitions, point.result_digests)
```

`based_on_revision` 是该次提交使用的父 Run 原修订号。快照展示该次提交所采纳的共享状态和节点进度。同一笔提交内的多个节点共用一个检查点。补丁保留的旧节点使用原事件的计划版本查找。

每个动态 DAG 最多保留最近 8 笔节点采纳检查点，并受 4 MiB 总容量限制。存量 Local 运行从加入该功能后的原提交开始保存。Temporal 可从带节点采纳事件的 History 重建。查不到对应的原提交或检查点超出保留范围时返回 `NotFound`，事件及业务回执按原规则保留。查询遵从原 Scope 和 Release。 [验收记录](../architecture/reviews/2026-12-02-workflow-node-checkpoints.md)

静态图也可查询节点检查点，查询时省略 `plan_revision`。 [静态图指南](static-workflows.md#读取节点当时的状态)

## 从历史计划启动独立分支

源 DAG 及其子 Run 进入终态并结算后，可按节点和原计划版本启动一个独立 Run。

```python
source = await runtime.aattach(saved_ref)
branch = await source.fork_from_checkpoint(
    "enrich", plan_revision=0, command_id="review-branch", budget=24
)
outcome = await branch.wait(wait_timeout=30)
```

分支从指定节点检查点当时已采纳的状态开始。若源图后来更改了输出绑定、替换了节点或重新规划，分支仍使用所选版本的计划。新 Run 从自己的计划版本 0 开始，在诊断的 `workflow["fork"]` 中记录源计划版本和节点。可传入新的 `input`，按原定义的输入 Schema 校验，供后续节点使用。

已采纳的节点结果可供分支调度器、Planner 和 Verifier 使用。后续子 Run 和审批使用新的身份及预算，源子 Run 的 Action 和业务效果回执留在原记录中。相同 `command_id` 和请求返回原分支回执，即使源检查点后来过期。

Local 在补丁和重规划前保存可执行证据。Temporal 从源 History 重建同一份证据，并在派发新节点前通过受管理 Activity 校验源 Workflow。两侧最多保留八个退役计划，合计 4 MiB。新分支仍需要节点采纳检查点，缺少任一证据时返回 `NotFound`。早期 Local 退役计划可能仅保留查询所用的观察证据。

Temporal 应用通过 `from relf_agent import build_temporal_worker` 或 Runtime Assembly 启动支持新 Workflow 类型的 Worker。该路径需要支持 Worker 插件的 SDK，源证据跨 Workflow 传输上限为 1 MiB。回放使用包级 `replay_temporal_history`。

当前覆盖 Local、scoped Temporal、普通公共部署协议 2 和 Coding composition 公共协议 3 的独立 DAG。Local 同库 SQLite、scoped Temporal History 和公共 Registry 4 非 Coding History 的 Session Turn 可指定新 Session ID 使用同一接口。记录流、原生会话历史、图像输入和补偿使用各自的恢复契约。 [Local 会话分支](session-api.md#从-local-session-turn-的检查点建立分支) · [Temporal 会话分支](session-api.md#从-scoped-temporal-session-turn-建立分支) · [公共部署](deployment-admission.md#从检查点启动公共部署分支)

## Nested members

Team and dynamic members accept `AgentSpec`, `WorkflowSpec` sequences,
`GraphWorkflowSpec`, `TeamSpec` and `DynamicWorkflowSpec`. Static graph nodes retain
their current Agent/Tool/Transform contract; arbitrary nested nodes are not added.
Every delegated workflow has its own Run and Session, links to its parent and pins
its own release plus the parent's release. Changes to ancestor configuration prevent
new dispatch by descendants. Parent cancellation/failure propagates to children.

The parent atomically reserves the child's entire credit cap before submission.
Recursive settlement charges actual descendant spend after completion; unresolved
effects retain conservative holds. Failure does not release the root Session while
a real descendant handler is still running. Execution depth defaults to a maximum
of eight, with `max_depth` available to tighten it. Definitions also have separate
limits of eight structural levels, 256 components and 1 MiB finite JSON.

```shell
relf init my-dag --template dag
cd my-dag
python -m agent_app --input hello --command-id first
relf --db .ralf/runs.sqlite --format text inspect RUN_ID
```

`--template nested` creates a DAG delegating to a team. Both packaged starters use
offline Echo/rule planning and require no model key. Runtime catalogs include
`dag-rule` and `dag-model` planner factories. Preserve original profiles and code
for recovery. Existing ten dev14 starter definitions and legacy flat serialization
remain unchanged; new nested/DAG parents need dev15. Temporal's current capability
subset refuses these definitions rather than routing them to local execution.

See [orchestration](orchestration.md), [static graphs](static-workflows.md) and
[planning evaluation](planning-evaluation.md) for related contracts and evidence.

Downgrading new nested records to dev14 is unsupported: the actual old wheel stops before dispatch, but its older definition reader may raise KeyError instead of a typed compatibility error. Keep dev15 for those Runs; legacy dev14 native/static/flat Runs are verified to continue under dev15.
