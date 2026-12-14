# 静态图 Workflow

当前维护源码支持单 Coordinator 的静态串行／显式有界并行图：依赖、条件、输入映射、显式合并和持久恢复。串行 Agent／Transform 图使用计划 v1；含受管理 Tool 或异步 NodeExecutor 的串行图使用 v2，见[工具节点指南](managed-tools.md)与[异步节点指南](managed-async-nodes.md)。并行计划使用 v3，见[并行指南](parallel-workflows.md)。显式声明[共享状态](#共享状态与字段合并)的图使用 v4。配置[成功数门槛](parallel-workflows.md#首次成功与成功数门槛)的图使用 v5。本页限定静态图。已交付的动态规划、团队及嵌套范围见[当前能力](implementation-status.md)。

## 1. 安装后直接运行

```sh
relf init my-graph --template graph
cd my-graph
python -m agent_app --input urgent --command-id urgent-task
python -m agent_app --input hello --command-id routine-task
```

编辑 `graph.json` 改 Agent、依赖、分支和结果映射；编辑 `runtime.toml` 改 Provider 与版本。模板使用离线回显，验证图执行和装配，不证明模型任务质量。输出包含所选分支的 `{echo, label}`，被跳过分支为显式 null。

```sh
python -m agent_app --input urgent --command-id queued-task --submit-only
relf --config runtime.toml resume RUN_ID
relf --config runtime.toml --format text inspect RUN_ID
```

替换 `RUN_ID` 为提交返回的 ID。`inspect` 显示计划和每个节点的状态；从其他目录运行时使用相同的绝对 `--db` 与 `--config` 路径。只读 SQLite 检查不会启动工厂或取得执行租约。

同一模板另有无需模型的 async Tool 应用 `python -m agent_app.tool_graph`，使用独立的 tool-runtime.toml、tool-graph.json 和恢复工厂，见[工具节点指南](managed-tools.md#安装后配置异步-tool-流程)。原 graph.json／runtime.toml 不需要修改。

## 提交前预览编排

`relf preview` 读取 JSON／TOML 声明，默认返回节点、依赖、组件名称及定义摘要。
同一个命令也支持 Agent、顺序 Workflow、动态 Workflow、Team 和嵌套成员。

```sh
relf preview --spec workflow.json
relf --format text preview --spec workflow.json
relf preview --spec workflow.json --mermaid > workflow.mmd
relf --config runtime.toml preview --spec workflow.json --input-json '{"record":"DEMO-1"}'
```

静态图显示已声明的依赖和条件节点。Team 和动态 Workflow 标记运行时选择，
显示可用成员及它们各自的拓扑。动态 DAG 采纳后可用
`relf preview --run RUN_ID` [查看或比较已采纳版本](dynamic-dag.md#查看已采纳的计划版本)。
执行进度使用 `relf inspect RUN_ID` 或原 [Run 检查点](#读取节点当时的状态)。

`--input-json` 用于校验样例和根输入 Schema。提供 `--config` 时，会用内置组件
验证器预检目录的默认 Profile，报告其版本及摘要。预览阶段只读取声明，实际
组件解析、凭据、工具审批及连接由运行时校验。SDK 使用 `preview_definition()`
生成相同拓扑，可用 `preview_mermaid()` 输出 Mermaid 文本。注册了自定义
验证器时，使用带对应 Registry 的 `RuntimeBuilder.validate_profile()`。
[验收](../architecture/reviews/2026-12-03-workflow-preview.md)

## 2. Python 定义与默认组件

```python
import asyncio
from relf_agent import (
    AgentSpec,
    GraphNode,
    GraphWorkflowSpec,
    InputMap,
    Literal,
    RuntimeBuilder,
    RuntimeProfile,
    ValueRef,
)

flow = GraphWorkflowSpec(
    "report",
    [
        GraphNode("prepare", transform="identity"),
        GraphNode(
            "answer",
            agent=AgentSpec("answer", "Answer using the supplied input."),
            depends_on=("prepare",),
            input=InputMap({"task": ValueRef("prepare"), "language": Literal("中文")}),
        ),
    ],
    output=ValueRef("answer"),
)
profile = RuntimeProfile(
    "local-graph",
    "1",
    {"default": {"adapter": "offline-echo"}},
)
with RuntimeBuilder().build(profile, ".ralf/graph.sqlite") as engine:
    handle = engine.submit(flow, "prepare a report", command_id="report-001")
    print(asyncio.run(engine.drive(handle.run_id)))
    print(engine.diagnostics(handle.run_id).workflow)
```

节点声明顺序不要求拓扑顺序；默认解释器从满足依赖的节点中按声明顺序选择一个执行。Agent 节点走原有模型／工具循环，继承输出验收、审批、预算、效果核验、取消及独立响应／回执采纳协议。注册工具和真实模型的步骤见[工具扩展](extending.md)与[模型接入](model-adapters.md)。

静态图也可提交 `VisionInput`，通过 `GraphNode.include_images` 指定接收原图的 Agent。见[图 Workflow 图片路由](vision-inputs.md#在图-workflow-中指定读图节点)。

### 声明 Workflow 输入 Schema

`GraphWorkflowSpec`、`DynamicWorkflowSpec` 和 `TeamSpec` 可设置
`input_schema`。下面的工单流程要求输入包含字符串 `ticket_id`。

```python
from relf_agent import GraphNode, GraphWorkflowSpec, ValueRef

workflow = GraphWorkflowSpec(
    "ticket",
    [GraphNode("read", transform="identity", input=ValueRef(path=("ticket_id",)))],
    input_schema={
        "type": "object",
        "properties": {"ticket_id": {"type": "string", "minLength": 1}},
        "required": ["ticket_id"],
        "additionalProperties": False,
    },
)
```

同名字段也可写入 JSON／TOML 定义。使用 JSON Schema Draft 2020-12，
支持 schema 内的引用，例如 `#/$defs/ticket`。验证过程只解析固定资源。
设置 `input_schema=None` 表示省略输入约束。使用布尔 schema `False`
可以拒绝全部输入。

校验在原执行权威接纳 Run 前进行，涉及嵌套成员时检查成员实际收到的
输入。Schema 随原定义持久化，并计入静态计划摘要。`GraphState.schema`
约束共享状态，`output_schema` 约束输出。图片输入按原规则
检查图片，并把文本部分交给输入 Schema。

Session 在打开时固定定义，在每次实际 Turn 提交时检查输入。输入无效
时不接纳 Turn。用新的 `command_id` 提交修正后的会话请求。已接纳的
请求仍用原 ID 获取同一回执。

使用固定发布的 Temporal 部署需为新任务选择匹配的新 Worker。已有
固定发布的任务和 Session 请沿原发布及其匹配的 Worker 恢复。

### 校验节点绑定后的输入

`GraphNode(input_schema=...)` 可以为 Agent、纯转换、Tool 或
NodeExecutor 单独声明约束。先解析节点的 `input` 绑定，再校验得到的
业务值。下面的节点只接收大于零的整数。

```python
from relf_agent import GraphNode, ValueRef

amount = GraphNode(
    "amount",
    transform="identity",
    input=ValueRef(path=("amount",)),
    input_schema={"type": "integer", "minimum": 1},
)
```

校验失败时，该节点尚未进入派发或审批。条件跳过的节点无需解析输入。
为 `AgentSpec` 声明的输入 Schema 也适用于图节点。节点和 Agent 均有
声明时，绑定后的输入需通过两次校验。[Agent 输入](agent-api.md#validate-agent-input)
自定义解释器或并行调度器选择的输入同样会被执行权威复核。自定义编译器
需保留原节点 ID 下的显式输入 Schema。Schema 随计划保存，恢复已派发
节点时使用原输入和回执。

绑定失败或输入不满足 Schema 时，原 Run 的错误中会记录
`node_input.node_id` 与 `node_input.stage`。重连后可通过 SDK、事件或
CLI 查到这两个字段。缺失的必要引用属于 `binding`，输入 Schema
校验失败属于 `schema`。[重连后检查失败](agent-api.md#inspect-a-failed-run-after-reconnecting)

NodeExecutor 的节点 Schema 校验传给 `execute` 的 `input`。注册
`NodeExecutorSpec` 时声明的 `input_schema` 和 `config_schema` 也按原
契约独立执行。Tool 节点按绑定产生的完整参数对象校验。

## 3. 值引用、分支与合并

`ValueRef()` 引用原始输入；`ValueRef("read", ("items", 0))` 引用已完成节点的对象字段／数组元素。引用其他节点时，它必须是当前节点的依赖祖先。缺失、错误容器类型或被跳过的节点默认报错；`required=False, default=...` 显式选择回退。**null 是实际值，不能被缺失回退覆盖。** 字符串路径访问对象，非负整数路径访问数组；不支持任意表达式或 Python eval。

```python
from relf_agent import BranchCondition, GraphNode, InputMap, ValueRef

branches = [
    GraphNode("left", transform="identity", when=BranchCondition(ValueRef(), "left")),
    GraphNode("right", transform="identity", when=BranchCondition(ValueRef(), "left", negate=True)),
    GraphNode(
        "join",
        transform="identity",
        depends_on=("left", "right"),
        allow_skipped_dependencies=True,
        input=InputMap(
            {
                "left": ValueRef("left", required=False),
                "right": ValueRef("right", required=False),
            }
        ),
    ),
]
```

条件按规范 JSON 比较，`true` 与 `1` 不相等。条件为假时节点标为 skipped；默认依赖被跳过节点的后继也跳过。分支合并需要显式允许被跳过的依赖，并为其结果选择可选引用。普通图省略 `output` 时，返回已完成节点的 ID／结果映射。配置 `output` 时按绑定组成结果，可配 `output_schema` 验收，包括有意返回 null。模型自身的空输出仍遵循 Agent 的公共最终输出校验。

当前图遇到执行失败即整体失败；未执行节点保留 pending，已完成结果可诊断。取消停止后续调度，待执行／活跃节点标为 cancelled；已派发效果和晚到证据继续追踪。图默认串行；开启并行使用 max_concurrency，仍没有自动业务回滚。

### 按指定顺序组装数组

`InputList` 可用于节点输入和 Workflow 输出。数组顺序由绑定声明决定，并行节点完成顺序不会影响结果。每项均可使用引用、常量、对象或另一层数组。

```python
from relf_agent import InputList, InputMap, Literal, ValueRef

output = InputList(
    (ValueRef("right"), InputMap({"answer": ValueRef("left")}), Literal(None))
)
```

此绑定返回三项，依次为 `right` 的结果、包含 `left` 结果的对象和 `null`。用于某个节点的输入时，应先声明相应的依赖。每个数组最多 256 项，`InputMap` 和 `InputList` 共享 32 层嵌套上限。空数组也可以显式声明。

JSON 定义使用 `{"kind": "array", "items": [...]}`，其中每个元素都是完整的绑定对象。静态图和动态 DAG 使用同一格式。运行带该绑定的定义需要使用支持它的 SDK 和 Worker。

### 共享状态与字段合并

`GraphState` 声明初始 JSON、各字段的 reducer 和可选快照 Schema。标记 `writes_state=True` 的节点输出部分字段的对象。下游节点通过 `ValueRef("$state")` 读取已完成的依赖祖先，或用 `ValueRef("$state", ("total",))` 只取一个字段。分支条件也可以读取状态。

```python
from relf_agent import GraphNode, GraphState, GraphWorkflowSpec, Literal, ValueRef

flow = GraphWorkflowSpec(
    "merge-results",
    [
        GraphNode("left", transform="identity", input=Literal({"notes": ["left"], "total": 2}), writes_state=True),
        GraphNode("right", transform="identity", input=Literal({"notes": ["right"], "total": 3}), writes_state=True),
        GraphNode("join", transform="identity", depends_on=("left", "right"), input=ValueRef("$state")),
    ],
    state=GraphState(initial={"notes": [], "total": 0}, reducers={"notes": "append", "total": "sum"}),
    max_concurrency=2,
)
```

内置 reducer 包括 `replace`（覆盖）、`append`（追加列表）、`sum`（累加整数）、`merge`（浅合并对象）和 `merge_by_id`（按 ID 合并有序记录）。引擎使用固定拓扑顺序合并，同一层按节点声明顺序。上例中即使 `right` 先完成，`notes` 仍为 `["left", "right"]`，`total` 为 `5`。跳过的节点不产生更新。共享状态图省略 `output` 时返回最终状态，也可以用显式绑定选择输出。

状态由原节点结果重建，Local 使用原 Run 记录，Temporal 使用 History。非法字段或 reducer 类型使 Run 失败。`schema` 校验初始值、每次读取和最终状态，单个快照最多 1 MiB。节点可用自己的 `output_schema` 进一步限制可写字段。Local 示例使用内置 transform，Temporal 可将同样的状态声明用于受支持的 Agent 和受管理节点。JSON/TOML 通过 `state` 和节点的 `writes_state` 声明同一契约。

### 显式重置共享状态字段

追加型字段收到空列表时会保留已有条目。需要在阶段切换时清空列表、重置计数
或替换整组记录，可以先在 `GraphState.overwrite_fields` 中声明允许覆盖的字段，
再从写节点返回 `state_overwrite(value)`。

```python
from relf_agent import GraphState, state_overwrite

state = GraphState(
    reducers={"notes": "append", "retries": "sum"},
    initial={"notes": ["上一轮"], "retries": 2},
    overwrite_fields=("notes", "retries"),
)
clear = {"notes": state_overwrite([]), "retries": state_overwrite(0)}
assert state.project([clear, {"notes": ["本轮"], "retries": 1}]) == {
    "notes": ["本轮"],
    "retries": 1,
}
```

在实际图中让 `writes_state=True` 的节点输出这个补丁。JSON 中单个字段的
覆盖写法为 `{"$overwrite": []}`，并可用 `state.to_dict()` 导出对应状态声明。
覆盖值仍须满足字段类型和快照 Schema，后续普通更新继续使用原 reducer。
静态图与动态 DAG 按原拓扑及声明顺序采纳。Team 按原派发顺序采纳，
并检查成员的字段写权限。下游看到重置后的状态，原节点回执和历史检查点继续保留。

### 按业务条件合并字段

`ConditionalReducer` 用版本化声明决定如何合并某个共享状态字段。例如，保留
评分更高的候选，并在同分时保留已有候选。

```python
from relf_agent import BranchComparison, ConditionalReducer, GraphState, ValueRef

state = GraphState(
    initial={"best": {"score": 0, "source": "initial"}},
    reducers={
        "best": ConditionalReducer(
            when=BranchComparison(
                ValueRef(path=("incoming", "score")),
                "gt",
                ValueRef(path=("current", "score")),
            ),
            then=ValueRef(path=("incoming",)),
        ),
    },
)
```

为声明了条件 reducer 的每个字段提供初始值。条件可复用等值、数值比较、
名单判断和组合条件。`ValueRef` 的路径从 `current` 或 `incoming` 开始，
分别读取该字段的旧值与节点提交的新值。`then` 和 `otherwise` 可引用其中一个
值或返回 `Literal`。省略 `otherwise` 时保留旧值。

静态图与动态 DAG 依拓扑及声明顺序投影，Team 依派发顺序投影。Team 的
`state_access` 仍负责控制成员能读写哪些字段。字段输出可继续由节点
`output_schema` 和状态 `schema` 校验。用 `state.to_dict()` 可获得同一声明的
JSON 结构，其中 `reducers.best` 包含 `kind = "conditional"` 和 `version = 1`。
提交此定义前，将接收任务的 SDK 和 Worker 升级到支持该声明的版本。

### 注册 Python reducer 节点

当业务合并需要自定义 Python 逻辑时，可把同步函数注册为一个受管理节点。
函数接收 `(current, incoming)` 并返回 JSON。节点按 `sources` 的显式顺序折叠
这些结果，然后提交一个字段的覆盖补丁。

```python
from relf_agent import (
    GraphNode, GraphState, GraphWorkflowSpec, Literal, NodeExecutorRegistry,
    register_state_reducer, state_reducer_node,
)


def weighted_score(current, incoming):
    return 2 * current + incoming


nodes = NodeExecutorRegistry()
register_state_reducer(
    nodes, weighted_score, name="weighted-score", field="score", version="1",
)

flow = GraphWorkflowSpec(
    "score",
    [
        GraphNode("first", transform="identity", input=Literal({"score": 2})),
        GraphNode("second", transform="identity", input=Literal({"score": 3})),
        state_reducer_node(
            "fold", executor="weighted-score", field="score", sources=("second", "first")
        ),
    ],
    state=GraphState(
        {"score": "replace"}, {"score": 1}, overwrite_fields=("score",)
    ),
    max_concurrency=2,
)
```

把 `nodes` 传给 `LocalEngine(workflow_executors=nodes)`。上例的最终状态是
`{"score": 12}`。在 Temporal 的图中，给 `TemporalRuntime` 注册同一个
`workflow_executors`，并用该发布已支持的 Agent 或受管理节点提供来源结果。
使用 Profile 时，可以让 `workflow_executors` 组件工厂返回这个 Registry。
[受管理节点装配](managed-async-nodes.md#sdk-注册与完整-json)

每个 reducer 节点绑定一个有初始值、已允许覆盖的字段，最多依赖 64 个
来源节点。来源节点分别返回含该字段的 JSON 对象，归并节点负责提交新状态。
受管理节点沿用原预算和审批，可通过 `requires_approval=True` 启用审批。
业务函数应保持无外部副作用，应用应给影响函数行为的配置和依赖使用独立版本。
后继节点、检查点和 History 回放读取已采纳的结果。

### 组合分支条件

`BranchGroup("all", [...])` 要求全部条件满足，`BranchGroup("any", [...])` 要求
任一条件满足。组和叶条件都支持 `negate=True`。例如，当任务允许发布且人工选择西区
或任务已标记加急时，才运行发布节点。

```python
from relf_agent import BranchCondition, BranchGroup, GraphNode, ValueRef

publish = GraphNode(
    "publish",
    transform="identity",
    depends_on=("environment",),
    when=BranchGroup("all", [
        BranchCondition(ValueRef(path=("allow_publish",)), True),
        BranchGroup("any", [
            BranchCondition(ValueRef("environment", ("reply", "region")), "west"),
            BranchCondition(ValueRef(path=("urgent",), required=False, default=False), True),
        ]),
    ]),
)
```

组内按声明顺序求值并短路。执行权威仍在接纳定义时检查所有叶引用及依赖，
包括本次求值可能跳过的叶。等值比较遵循原 JSON 规则。条件最多嵌套 16 层，
每棵条件树最多 256 项，包含组和叶。配置序列化为
`{"kind":"all","conditions":[...],"negate":false}`，叶继续使用
`{"value":...,"equals":...,"negate":false}`。恢复时由原任务输入和已采纳结果求值。
提交带组合条件的定义前，将接收定义的服务和 Worker 升级到支持 `BranchGroup` 的版本。

### 按数值阈值选择分支

用 `BranchComparison` 比较原输入或已完成节点中的数值。下面的节点仅在
人工确认的数量达到任务输入中的最低值时执行。也可以把第三个参数写成
固定数字，例如 `10`。

```python
from relf_agent import BranchComparison, GraphNode, ValueRef

reserve = GraphNode(
    "reserve",
    tool="reserve_inventory",
    depends_on=("review",),
    when=BranchComparison(
        ValueRef("review", ("quantity",)),
        "gte",
        ValueRef(path=("minimum",)),
    ),
)
```

`lt`、`lte`、`gt`、`gte` 分别表示小于、小于等于、大于、大于等于。
两侧都必须是有限 JSON 数字，整数和小数可直接比较。布尔值、数字字符串和
空值会触发校验失败。原 `negate` 反转比较结果，`BranchGroup` 可以组合
数值与等值条件。两侧的引用都受原输入和祖先节点约束，恢复沿用原声明及
已采纳的数据。

配置里的比较条件使用 `{"kind":"compare","value":...,"operator":"gte","operand":10}`。
`operand` 也可填写 `ref` 声明。发布前升级接收定义的服务和 Temporal Worker。
[验收](../architecture/reviews/2026-12-03-numeric-workflow-conditions.md)

### 按名单选择分支

`BranchMembership` 判断一个完整的 JSON 值是否出现在数组中。名单可以
写在定义里，也可以读取原输入或已完成的依赖节点。下面的路由只在目标
区域出现在人工复核返回的名单里时运行。

```python
from relf_agent import BranchMembership, GraphNode, ValueRef

route = GraphNode(
    "route",
    transform="identity",
    depends_on=("review",),
    when=BranchMembership(
        ValueRef(path=("region",)),
        ValueRef("review", ("allowed_regions",)),
    ),
)
```

固定名单可写成 `["east", "west"]`。使用 `negate=True` 判断未命中。
元素比较遵循原 JSON 等值规则，布尔值 `false` 和数字 `0` 分开处理。
空数组没有匹配项。字符串或对象作为名单会触发校验失败。判断基于原输入和
已采纳结果，和其他条件一样可放进 `BranchGroup`。

配置里的条件使用 `{"kind":"membership","value":...,"collection":["east","west"]}`。
`collection` 也可填值引用。发布带这一条件的定义时，使用支持它的服务和 Worker。
[验收](../architecture/reviews/2026-12-03-workflow-membership.md)

### 按 ID 合并记录

使用 `merge_by_id` 保存可编辑的消息、草稿或业务记录。记录是带有 `id` 的 JSON 对象。ID 是最长 512 个字符的非空白字符串，区分大小写。初始列表和每次更新各自要求 ID 唯一。

```python
from relf_agent import GraphState

state = GraphState(
    initial={"messages": [{"id": "draft", "text": "待审阅"}, {"id": "old", "text": "旧稿"}]},
    reducers={"messages": "merge_by_id"},
)
patch = {
    "messages": [
        {"id": "draft", "text": "已核对"},
        {"id": "old", "$remove": True},
        {"id": "note", "text": "引用已补齐"},
    ],
}
assert state.project([patch]) == {
    "messages": [{"id": "draft", "text": "已核对"}, {"id": "note", "text": "引用已补齐"}]
}
```

更新已有 ID 会替换整条记录并保留位置。新 ID 追加到尾部。删除使用仅含 `id` 和 `"$remove": true` 的对象，初始状态只接受普通记录。移除缺失 ID 不产生记录，删除后重新加入该 ID 会追加到尾部。快照 Schema 校验合并后的记录，原更新仍保存在对应 Run 记录或 Temporal History 中。

静态图和动态 DAG 按拓扑及节点声明顺序合并，Team 按成员派发顺序合并。多个节点更新同一 ID 时，顺序靠后的变更生效。已有部署同时支持新定义时，应先让接收任务的进程和 Worker 安装包含该 reducer 的版本，再提交新定义。

## 4. 自定义组件

`WorkflowCompiler` 和 `WorkflowInterpreter` 都是纯同步端口，分别返回 `ExecutionPlan` 和 `WorkflowSelection`。默认 `StaticWorkflowCompiler` 将 Agent、顺序 Workflow 和图编译为上述 v1–v5 计划。executor 声明纯转换为原 ToolNode。解释器可在已满足依赖的节点中改变选择顺序。引擎独立检查所选节点、输入、跳过集合和完成结果，禁止它绕过计划约束。

`NodeTransform` 是纯同步的 JSON 数据计算。默认 `IdentityTransform` 复制输入，只接受空配置。自定义示例：

```python
from relf_agent import GraphNode, GraphWorkflowSpec, LocalEngine, SQLiteStore, ToolRegistry


class SumValues:
    identity = {"kind": "sum-values", "version": "1"}

    def transform(self, input, config):
        return sum(input[config["field"]])


flow = GraphWorkflowSpec(
    "sum",
    [
        GraphNode(
            "total", transform="sum", config={"field": "values"}, output_schema={"type": "number"}
        )
    ],
)
engine = LocalEngine(
    SQLiteStore(".ralf/sum.sqlite"),
    providers={},
    tools=ToolRegistry(),
    workflow_transforms={"sum": SumValues()},
)
# Submit {"values": [1, 2, 3]} and drive; close the engine after owned work finishes.
```

配置工厂也可注册 `workflow_compiler`、`workflow_interpreter`、`workflow_transforms`；默认 adapter 分别为 `static`、`static`、`identity`，自定义映射由显式 `ComponentRegistry.register` 提供。异步节点使用 `workflow_executors` 组件，其默认 `identity` 工厂返回 NodeExecutorRegistry。参见[运行装配](runtime-assembly.md)。

变换不得调用数据库／网络、提交业务效果或启动线程；返回值必须已经是有限 JSON，awaitable、generator 和上下文管理器都不能代表完成。纯性是可信应用的契约，框架不会把任意 Python 代码变成安全隔离环境。需要外部 I/O 时使用受管理 Tool 或异步 NodeExecutor。

`GraphNode(executor="name", input=..., config=...)` 通过 `LocalEngine(workflow_executors=registry)` 选择已注册组件，调用 `async execute(input, config, context)`，传入完整 JSON、独立 config 和原 InvocationContext。NodeExecutorSpec 显式声明效果类别、版本、审批、成本与 Schema；Spec／节点输出 Schema 在原 Action 回执和结果保存后校验，失败保留已发生效果。NodeExecutorRegistry 借用组件，客户端关闭沿原应用或 BuildContext 的 owned／borrowed 契约管理。

内部保留 alias 对应的编译 ToolNode，包括 `from_plan` 往返，须与原计划、Manifest 和私有注册精确匹配；它不开放给 Agent.tools 或 tool_set binding。Local 串行、有界并行及 Team／Dynamic 嵌套图使用同一效果恢复路径。Temporal 通过原子 Run 执行已支持组合中的 executor，见[Temporal 节点指南](temporal-managed-nodes.md)。完整注册、JSON／TOML 装配及[离线审批／重开示例](../examples/managed_async_nodes.py)见[异步节点指南](managed-async-nodes.md)。

## 重连后查看图节点进度

对静态图或已采纳的动态 DAG，`AgentRun.workflow_progress()` 返回 `WorkflowProgress`。界面可用同一套字段展示 Local 或 Temporal。将 `RunRef` 存入业务记录后，用同一 Scope 和执行权威重连。

```python
from relf_agent import RunRef

handle = await runtime.aattach(RunRef.from_dict(saved_run_ref))
progress = await handle.workflow_progress()
if progress is not None:
    for node in progress.nodes:
        print(node.node_id, node.state, node.selected_dependencies, node.owner_run_id)
```

- `dependencies` 是声明的上游节点。普通节点的 `selected_dependencies` 排除可跳过的上游，成功数门槛节点返回原先固定的获胜集合。尚未采纳输入时该字段为 `None`。
- `owner_run_id` 引用实际执行节点的 Run。Local 静态节点由所在图 Run 托管。子 Run 尚未启动时，该字段可能为空。可用原运行时的 `areference()` 和 `aattach()` 查看拥有该节点的 Run。
- `state_revision` 标识本次父级观察，动态 DAG 另有 `plan_revision`。Temporal 子状态按父级已记录的观察展示，子 Run 可能已经继续推进。执行审批或回复问题时，从 `pending()` 或 `wait_for_control()` 获取当前控制目标和摘要。
- 视图只读，包含节点、依赖、状态和托管标识。用 `to_dict()` 转成可序列化对象。尚无已采纳 DAG 或 Run 类型没有节点图时，返回 `None`。节点的原始输入、结果及回执可沿原诊断接口查看。

附接后可多次刷新进度。Local 从原事务读节点与所属子 Run 的状态。当前 Temporal Worker 在一次只读查询中核对原 Release 并返回进度元数据。旧 Worker 返回原状态格式时，客户端使用兼容诊断路径并复核 Release。载荷实测和验证范围见[进度查询验收](../architecture/reviews/2026-12-02-compact-workflow-progress.md)。

远端应用在宿主启用 [A2A 进度扩展](http-run-controls.md#read-workflow-progress) 后，可用同一类型化视图读取原 Task。

## 读取节点当时的状态

静态图通过 `AgentRun.node_checkpoint(node_id)` 查询节点完成、跳过或被父流程采纳为失败时的状态。

```python
handle = await runtime.aattach(RunRef.from_dict(saved_run_ref))
point = await handle.node_checkpoint("enrich")
print(point.transitions, point.graph_state, point.result_digests)
```

静态图的 `plan_revision` 为 `None`，`proposal_digest` 保存编译计划的摘要，`based_on_revision` 是当次提交使用的父 Run 原修订号。Local 内联节点使用图的原 Run 身份，Temporal 节点使用原事件中的子 Run 身份。同一笔提交采纳的节点共用一个检查点。

Local 和 Temporal 各从原提交提供只读查询，每个 Run 最多保留最近 8 笔、合计 4 MiB。已过期检查点或从未采纳的节点返回 `NotFound`。早期 Local 执行从此功能加入后的新提交开始保存，带节点采纳事件的 Temporal History 可以重建。动态 DAG 使用同一接口并传入原事件的 `plan_revision`。 [验收记录](../architecture/reviews/2026-12-02-static-node-checkpoints.md)

## 在 Local 和 Temporal 从检查点启动独立 Run

源 Run 到达终态且工具、预算和恢复义务已结算后，可从保留的静态图检查点启动独立分支。分支使用原编译计划和组件版本，复用该检查点当时已采纳的结果与路由状态。等待、审批、取消和重连使用分支自己的 `AgentRun`。

```python
source = await runtime.aattach(RunRef.from_dict(saved_run_ref))
branch = await source.fork_from_checkpoint(
    "enrich",
    command_id="experiment-42",
    input={"variant": "review"},
    budget=24,
)
outcome = await branch.wait(wait_timeout=30)
print(branch.ref.to_dict(), outcome.snapshot.state)
```

- 省略 `input` 会沿用源输入。传入新值时按原图的输入 Schema 校验，由分支后续节点读取。已采纳的上游值仍来自检查点。
- 分支拥有自己的 Run、预算、Action 和审批。源 Run 的业务效果回执留在源 Run，后续节点可以产生新的外部效果，仍受原工具策略约束。
- 相同 `command_id` 和请求返回原分支回执，重试无需重新读取源检查点。新命令需要源检查点仍然保留。通过分支诊断的 `workflow["fork"]` 或 `graph_fork_adopted` 事件查看来源和采纳摘要，复用节点的实际执行仍可在源 Run 中查询。
- 目前支持 Local、scoped Temporal、普通公共部署协议 2 和 Coding composition 公共协议 3 的独立静态图。已结算的 Local 同库 SQLite、scoped Temporal History 及公共 Registry 4 非 Coding History 会话可指定新 Session ID 启动分支。原生模型会话历史、图像输入和补偿节点的图暂不适用。Local 源图若只通过该次提交的 `deadline_at` 启用截止时间协议，且宿主没有配置同一协议，无法重建其 Release。 [Local 会话分支](session-api.md#从-local-session-turn-的检查点建立分支) · [Temporal 会话分支](session-api.md#从-scoped-temporal-session-turn-建立分支)
- Temporal 使用专用 Workflow 类型。Worker 在执行任何新节点前，向源 Workflow 的原执行实例读取并核对计划和结果，将核对结果记录进新 History。之后的重连和回放消费这份 History。旧 Worker 需要升级后才可处理该类型。源请求、计划和种子证据的查询响应上限为 1 MiB。

动态 DAG 使用同一接口，并传入原计划版本。公共部署分支沿用 Registry 的容量与退休流程。 [动态 DAG](dynamic-dag.md#从历史计划启动独立分支) · [公共部署](deployment-admission.md#从检查点启动公共部署分支) · [Local 验收](../architecture/reviews/2026-12-02-local-graph-checkpoint-forks.md) · [Temporal 验收](../architecture/reviews/2026-12-02-temporal-graph-checkpoint-forks.md)

### 在 Local CLI 查看和分支

```sh
relf --db app.sqlite checkpoint SOURCE_RUN_ID enrich
relf --db app.sqlite --config runtime.toml fork SOURCE_RUN_ID enrich \
  --command-id experiment-42 --input-json '{"variant":"review"}'
relf --db app.sqlite --config runtime.toml resume BRANCH_RUN_ID
```

第一条命令通过默认 Local Owner 只读查看指定节点的保留检查点，无需装配运行时。
第二条提交分支并返回 Run ID 和命令回执。用该 ID 调用 `resume`，遇到新审批时
按 `inspect` 返回的分支 Action 和摘要处理。可用原来的 `--factory` 替代
`--config`。动态 DAG 另传 `--plan-revision`，会话 Turn 另传尚未使用的
`--session-id`。省略 `--input-json` 会继承源输入，显式传 `null` 会提交 JSON null。
重试 SDK 提交过的命令时同时传原 `--source-release-digest`，并保持其他参数一致。

## 5. 版本与恢复

首次接受命令时编译一次，保存不可变计划与节点输入／结果，固定编译器、解释器、使用到的变换／executor 注册和计划摘要。重提相同调用方请求返回原回执；恢复消费原计划，不重新编译。组件或后端变化会拒绝继续；新配置只影响新任务，旧版本及数据需要保留。

已保存模型响应、效果观察或节点结果按各自恢复边界继续。Agent 会话保存使用稳定消息 ID，即使保存后、节点完成提交前退出，也不会重复追加或重执行业务效果。纯变换在其原子结果提交前崩溃可重新计算，因此不能隐藏外部效果。下游效果保证仍依赖幂等键或核验接口。

默认旧 Agent／顺序 Workflow 保留已有记录和 Manifest。工作流扩展端口目前作用于 Graph 入口；旧入口使用兼容执行路径。需要主动使用新计划路径时：

```python
from relf_agent import GraphWorkflowSpec, StaticWorkflowCompiler

# sequence is an existing WorkflowSpec.
# graph = GraphWorkflowSpec.from_plan(StaticWorkflowCompiler().compile(sequence))
```

这是新声明／新 Run，不能把旧 Run 在执行中切换为图。Graph Manifest 含新的工作流协议身份，dev9 不支持继续这些 Run。IR 当前为 v1/v2/v3，限制 256 节点、引用路径 32 段、计划序列化 UTF-8 大小 1 MiB；节点结果、容量和清理仍有后续治理工作。真实故障与测试证据见[实现进展](implementation-progress.md)，完整 M1 门槛仍见[验收协议](m1-acceptance.md)。
