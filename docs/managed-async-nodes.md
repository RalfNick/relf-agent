# 受管理异步 Workflow 节点

`GraphNode(executor=...)` 将完整 JSON 输入、独立 config 和原 `InvocationContext` 交给显式注册的异步组件。节点复用原 Action、审批、预算、效果核验和恢复日志，不需要模型，也不要求组件继承框架类。需要使用包含本能力的开发源码或验证安装包；原发行包的资格不能自动转用于本批能力；准确版本、安装验证及范围见[本批记录](../architecture/reviews/2026-11-04-managed-async-nodes.md)。

本页介绍 Local 单 Coordinator 的串行图、有界并行图，以及原 Team／Dynamic 中的嵌套图。2026-11-05 维护源码另增加显式启用的 [Temporal 受管理节点](temporal-managed-nodes.md)：复用同一 Registry，沿原 Parent History 和 Native 单 Tool 子 Run 执行，限于无会话组合。源码／准确隔离 wheel 各13项真实 Service 测试及各690项同组回归已通过，原完整源码回归为15479通过／1失败／908跳过；唯一失败确认为旧 ACK 测试夹具缺少 `_manifest`，仅补夹具后源码／准确安装原模块各8项通过，产品459文件未变，未重跑整轮，见[独立验收](../architecture/reviews/2026-11-05-temporal-managed-nodes.md)。原 Local 节点验证包不含此增量；本页的离线 SQLite 示例不授予真实模型、外部业务服务或 Temporal 资格。

## 运行同一份离线业务示例

[managed_async_nodes.py](../examples/managed_async_nodes.py) 模拟“审批后登记拣货回执”。输入是商品数组，config 独立指定示例仓库。业务客户端只写相邻的示例 SQLite 数据库，不读取密钥、不访问网络、不下载组件，也不修改实际库存。

在已经安装本批 SDK 的 Python 环境中运行：

```sh
python examples/managed_async_nodes.py --db /tmp/managed-node-demo/runs.sqlite --command-id receipt-001
python examples/managed_async_nodes.py --db /tmp/managed-node-demo/runs.sqlite --command-id receipt-001
```

也可以将同一个脚本复制到应用目录，保持文件名 `managed_async_nodes.py`，从任意目录以脚本绝对路径运行。脚本内部使用固定的应用模块入口，不能在恢复前重命名文件或改变代码版本。安装依赖由运行方事先完成，脚本不会自动安装。

首次运行在审批前关闭 Engine，然后重新打开同一执行库，批准原 Action 并完成业务；再次打开 Engine 重放提交和审批命令。输出包含原 submission／approval 回执、action_id、effect_key 和实际请求数。

| 字段 | 第一次运行 | 相同请求第二次运行 |
| --- | --- | --- |
| initial_state | waiting_approval | succeeded |
| requests_this_process | 1 | 0 |
| requests_total／effects_total | 1／1 | 1／1 |
| receipt_replay_matches | true | true |
| spent | 2 | 2 |

两次的 run_id、action_id 和 effect_key 相同。执行库保存框架权威记录；`runs.sqlite.business.sqlite` 保存独立的示例业务事实。业务表以原 effect_key 去重并检查相同键对应相同参数，这是示例的实际幂等保证，不能仅由框架声明推导。

希望在两个独立进程间观察审批等待，可使用另一组命令：

```sh
python examples/managed_async_nodes.py --db /tmp/managed-node-pause/runs.sqlite --command-id receipt-002 --pause-before-approval
python examples/managed_async_nodes.py --db /tmp/managed-node-pause/runs.sqlite --command-id receipt-002
```

第一条返回 waiting_approval，requests_total／effects_total 均为 0；第二条重开并完成原审批。相同 command_id 必须保持定义、输入、预算及会话参数相同。新的业务操作使用新 ID，不通过修改原请求重新执行。省略 `--db` 时使用临时目录，运行结束后删除示例数据库；跨进程演示需要显式保存同一个路径。

## SDK 注册与完整 JSON

示例的 `RecordReceipt` 是普通 Python 类，公开端口为：

```python
class RecordReceipt:
    @property
    def identity(self):
        return {"kind": "example-receipt-node", "version": "1", "ledger": str(self.client.path)}

    async def execute(self, input, config, context):
        # input 是整个商品数组，不展开成函数 kwargs。
        return self.client.record(input, config, context.effect_key)

    async def reconcile(self, input, config, context):
        receipt = self.client.receipt(context.effect_key)
        return None if receipt is None else EffectObservation(receipt, "offline-ledger")
```

完整代码还包含借用客户端的构造、一次异步让出和独立 Schema。注册及图声明使用公共 SDK：

```python
from relf_agent import GraphNode, GraphWorkflowSpec, NodeExecutorRegistry, NodeExecutorSpec, ValueRef

nodes = NodeExecutorRegistry()
nodes.register(
    NodeExecutorSpec(
        "receipt", "Record an offline example receipt",
        effect="idempotent_write", version="1", requires_approval=True, cost=2,
    ),
    RecordReceipt(client),
)
flow = GraphWorkflowSpec(
    "receipts",
    [GraphNode("record", executor="receipt", config={"warehouse": "offline-demo"})],
    output=ValueRef("record"),
)
# LocalEngine(store, providers={}, tools=ToolRegistry(), workflow_executors=nodes)
```

执行完整业务请使用脚本的 `make_registry(client)` 和 `workflow()`，保留其完整 config／Schema，而不是将上面的节选覆盖到已有 Run。输入可以是对象、数组、字符串、数值、布尔或 null；只有满足该注册的 input_schema 时才派发。config 始终是独立对象，可用 config_schema 限制。input_schema 默认 True，config_schema 默认 object，output_schema 默认 None；effect 必须显式填写。

注册要求非空 JSON identity 和真正的 async execute；可选 reconcile 也必须是真正异步方法。async callable 对象同样支持。同步函数返回 coroutine、generator 或上下文管理器不能充当此端口。直接方法、代码入口和声明身份在派发及结果接收边界复核；组件内部客户端、闭包和外部依赖仍需要集成方通过版本／identity 固定，不能把这些检查理解为任意 Python 沙箱。

2026-11-09 的后续维护补齐 Local 注册表本身的公共端口固定，与 Temporal 现有范围一致：`manifest`、`manifests`、`tool`、`get`、`check`、`validate_output`。初始合法自定义仍可使用；Engine 配置后不要替换这些入口来更新规则，尤其不能替换输出校验以改变既有 Run 的 Schema。更改业务规则应使用新定义／版本和匹配宿主。该检查不递归追踪任意私有辅助函数，也不会撤销已经发生的业务效果。提交后、派发前发现漂移会拒绝执行；本轮覆盖的处理器await期间漂移且回执已保存的场景中，原Run返回 `failed/definition_mismatch`，回执仍留在原Action中。冷恢复只采纳／结算原回执，不重新调用业务处理器，也不把原失败终态改成成功。尚未确认效果的路径继续按原unknown核验，不能据漂移一概推断业务未执行。

准确私有候选 `0.1.0a8+guards.34d5fe53e3fe66ef` 的源码／目录外安装同603项、独立运行依赖10条及sdist464产品一致检查通过；完整离线15718通过／913条件跳过、零失败／错误，共16631项，JUnit2347.255秒。边界、原夹具失败和精确制品见[本轮维护](../architecture/reviews/2026-11-09-framework-maintenance.md)与[当前交付](current-delivery.md)。原包不自动包含此修复，推荐组合保持，不增加新的服务／平台资格。

## 发布给后继节点的结果

Local 和 Temporal 都可以在 `NodeExecutorRegistry.register` 传入可选的 `output_policy`，在固定工具配置中声明哪些结果字段可用于后续编排。自定义组件工厂可返回同一个 Registry。NodeExecutor 的输入、配置、审批和效果核验沿原契约处理。

```python
from relf_agent import InputMap, NodeExecutorSpec, ToolOutputPolicy, ValueRef

nodes.register(
    NodeExecutorSpec(
        "receipt", "Record an offline receipt", effect="idempotent_write", requires_approval=True,
        output_schema={"type": "object", "required": ["effect_key", "items", "config"]},
    ),
    RecordReceipt(client),
    output_policy=ToolOutputPolicy(
        projection=InputMap({
            "effect_key": ValueRef(path=("effect_key",)),
            "total_units": ValueRef(path=("total_units",)),
        }),
    ),
)
```

`NodeExecutorSpec.output_schema` 校验原组件回执，`GraphNode.output_schema` 校验发布后的结果。后继节点、根输出和父级完成验证使用发布值。Action 和效果日志保留原回执，显式补偿仍可读取 `$effect`。如果策略拒绝发布，节点按所选模式失败或发布固定错误。固定错误继续执行时也须符合该图节点的输出 Schema。[工具输出策略](harness-guards.md#工具输出发布策略)

## 直接使用 Knowledge 检索节点

`register_retrieval_node()` 把现有 `KnowledgeContext` 注册为只读节点。它接受查询字符串，返回流程可继续绑定的原版本引用数组。检索发生在原 Action 允许派发后，可选审批和预算沿用已有节点契约。

```python
from relf_agent import (
    GraphNode,
    GraphWorkflowSpec,
    KnowledgeContext,
    LexicalRetriever,
    NodeExecutorRegistry,
    ValueRef,
    register_retrieval_node,
)

nodes = NodeExecutorRegistry()
register_retrieval_node(
    nodes,
    KnowledgeContext(LexicalRetriever(knowledge_store), namespace="manual"),
)
flow = GraphWorkflowSpec(
    "lookup",
    [GraphNode("search", executor="retrieve")],
    output=ValueRef("search"),
)
# Give LocalEngine or TemporalRuntime the same workflow_executors=nodes.
```

引用含 `value.text`、`value.source_uri` 和 `_knowledge` 中的来源 ID、版本及文本摘要。查询采用 `InvocationContext.scope` 和 Knowledge 声明中的 namespace。宿主可替换 Retriever 或接入[混合召回](hybrid-retrieval.md)，同时保留已有引用与校验契约。SDK 注册借用 Knowledge 资源，资源由调用者关闭。

Profile 的 `workflow_executors` 可选 `knowledge-retrieval`。默认复用 `sqlite-lexical`。下例可读现有 SQLite 知识库，`knowledge` 也可选择已经注册的同步或异步 Knowledge 工厂。

```json
{
  "workflow_executors": {
    "adapter": "knowledge-retrieval",
    "config": {
      "knowledge": {
        "adapter": "sqlite-lexical",
        "config": {"path": "manual.sqlite", "namespace": "manual"}
      }
    }
  }
}
```

检索和来源复核完成后才能发布引用。已确定的来源拒绝保留脱敏的原读取回执，节点的结果 Schema 拒绝该回执，后继节点收不到失效引用。已提交引用作为该 Run 的历史证据保留。需要当前版本时另发起查询。[恢复与安装验收](../architecture/reviews/2026-12-02-workflow-retrieval-node.md)

## Schema 引用与恢复

Local 维护源码支持 input/config 各自的 `$defs`、本地 `$ref`／`$dynamicRef` 和固定嵌入资源；编译包装保持独立引用根，不自动读取外部文件或 URL。Temporal 保留原 `#` 引用子集，不继承全部 Local 引用支持。冲突资源 ID 在注册前拒绝。原 Spec 不变，普通无引用 Manifest 保持；含引用的修复会改变对应包装身份，原任务需原版本恢复。详见[Schema 指南](schema-validation.md)与[本批验收](../architecture/reviews/2026-11-05-framework-boundaries.md)。原 nodes2 验证包不含此修复。

## 默认 identity 的 JSON／TOML 装配

默认 adapter 只复制完整输入，不访问业务服务；该装配工厂只接受空 config。以下两个文件等价，选择一个保存。

`node-runtime.json`：

```json
{
  "schema_version": 1,
  "default": {"name": "nodes", "version": "1"},
  "profiles": [{
    "name": "nodes",
    "version": "1",
    "providers": {},
    "components": {"workflow_executors": {"adapter": "identity", "config": {}}}
  }]
}
```

`node-runtime.toml`：

```toml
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

使用原装配入口运行，不需要 Provider：

```python
import asyncio
from relf_agent import GraphNode, GraphWorkflowSpec, RuntimeBuilder, ValueRef, load_catalog

profile = load_catalog("node-runtime.toml").default
flow = GraphWorkflowSpec(
    "copy", [GraphNode("copy", executor="identity")], output=ValueRef("copy")
)
with RuntimeBuilder().build(profile, "identity-runs.sqlite") as runtime:
    handle = runtime.submit(flow, [1, None, "完整输入"], command_id="copy-001")
    print(asyncio.run(runtime.drive(handle.run_id)).result)
```

实际混合 Agent 图仍需为 Agent 注册有效 Provider。identity Profile 和业务示例使用各自的数据库／定义，不能替换已接受任务的原 Profile。

## 通过原组件工厂替换

业务示例直接借用客户端，并在所有驱动与 Engine 结束后自行关闭。需要 Profile 管理生命周期时，在复制了示例脚本的应用目录显式注册工厂：

```python
from managed_async_nodes import ReceiptLedger, make_registry
from relf_agent import ComponentRegistry, RuntimeBuilder, RuntimeProfile
from relf_agent.errors import ValidationError

def validate_ledger(config):
    if set(config) != {"path"} or not isinstance(config["path"], str) or not config["path"].strip():
        raise ValidationError("Declare one local example ledger path")

def build_nodes(config, context):
    client = context.own(ReceiptLedger(context.path(config["path"])))
    return make_registry(client)

components = ComponentRegistry()
components.register("workflow_executors", "receipt-ledger", build_nodes, validator=validate_ledger)
profile = RuntimeProfile(
    "receipts", "1", {},
    {"workflow_executors": {"adapter": "receipt-ledger", "config": {"path": "business.sqlite"}}},
)
# with RuntimeBuilder(components, base_dir=app_directory).build(profile, run_db) as runtime:
#     使用同一脚本的 workflow()、ITEMS 及原审批流程。
```

validator 保持纯同步，不连接数据库；工厂创建客户端时立即登记到原 BuildContext。`own` 要求同步 close，`own_async` 要求异步 aclose。需要异步创建或关闭客户端时使用 `register_async`、`await RuntimeBuilder(...).abuild(...)` 和 `async with`／`await runtime.aclose()`；仍使用原资源台账，见[异步装配](async-assembly.md)。

NodeExecutorRegistry 始终借用组件，不自动调用 close/aclose。工厂以外创建的共享客户端由应用关闭；不要让两个 Runtime 同时拥有同一个客户端。退出前完成或取消并 await 自己的 drive Task，再排空实际工作、关闭 Engine／Runtime，最后关闭借用客户端。取消等待不证明真实执行或远端请求已结束。

## 组合多个节点工厂

SDK 可用 `NodeExecutorRegistry.combine(default_nodes, knowledge_nodes, business_nodes)` 组合已注册的节点。组合时固定节点目录，保留每个节点的原实现、Schema、审批和输出发布策略。组件继续由其原宿主持有。

Profile 的 `workflow_executors` 可以声明 `bundle`。例如，以下配置把默认节点、知识检索和宿主已注册的 `publish` 工厂装到同一目录。

```json
{
  "workflow_executors": {
    "adapter": "bundle",
    "config": {
      "sources": [
        {"adapter": "identity"},
        {"adapter": "knowledge-retrieval"},
        {"adapter": "publish"}
      ]
    }
  }
}
```

为每个节点保留唯一的注册名。已知的默认节点名称冲突会在资源构造前拒绝，自定义来源返回时发现冲突则由原装配器逆序关闭已创建的资源。所有来源都是同步工厂时可用 `build()`，包含异步工厂时用 `abuild()`。来源目录采用标准 `NodeExecutorRegistry` 执行端口，自定义行为由已注册的节点组件与策略提供。

Local 与 Temporal 使用相同的图和组合配置。等待下游审批时已经采纳的检索证据随原 Run 保留，重连后可按原 Action 继续。[恢复与装配验收](../architecture/reviews/2026-12-02-workflow-node-bundle.md)

## 原 Action、Schema 与效果恢复

纯编译器把 executor 声明转换成原 ToolNode：串行计划为 v2，有界并行为 v3。内部参数是 `{"input": 完整输入, "config": 节点配置}`，不是另一套调度协议。InputMap 支持有限递归，最多 32 层 map；编译包装自身占一层，因此 executor 原输入映射最多使用 31 层。普通图的引用、分支和并行限制继续适用。

内部 `__relf_node__:<name>` 是保留 alias，不属于 Agent.tools，也不能通过 tool_set binding 获得。编译后的 ToolNode（含 `from_plan` 往返）只有在原计划、Manifest 和私有注册都精确匹配时才能派发。模型看不到这些私有工具；自定义普通 ToolExecutor 仍处理普通工具，节点由固定私有适配器执行。适配器的 Registry 归属、直接方法与代码入口同样固定，变更后须恢复原实现再继续。策略和审批看到固定 ToolSpec 及完整包装参数。

调用沿原 `dispatch intent → effect_observation／receipt_received → ResultCommit → 节点完成` 推进。已有观察恢复不重新 execute／reconcile；Action 已完成而节点未完成时只继续结果验收。Spec.output_schema 和 GraphNode.output_schema 都在原回执、结果及预算事实保存后验收；失败保留已发生效果，不能重新执行业务写入来修复输出。非有限 JSON 无法形成可保存观察，仍需保留未知窗口。

| effect | 未知结果时的行为 |
| --- | --- |
| read_only | 优先恢复已有结果；无结果时按原权限与预算条件建立新读取 Attempt |
| idempotent_write | 优先核验；仅依赖下游实际保证的相同 effect_key／参数去重继续 |
| queryable_write | 必须注册 reconcile；无权威证据时停泊，不因暂时查不到而重写 |
| unqueryable_write | 无证据时等待人工核验，不自动补发未知写 |

`reconcile(input, config, context)` 返回 `EffectObservation` 或 None。`EffectObservation(None)` 表示已确认结果为 JSON null；直接 None 表示没有可采纳证据。人工确认继续使用 `engine.reconcile(..., command_id=...)` 的原命令去重。核验不拥有 Run 状态，也不负责业务重试。

取消阻止后继调度，已经发出的效果仍可能发生。晚到观察可以保留为效果证据；终态、已有 ResultCommit、实际运行归属和未知预算不会因取消而清零。原版本、组件身份、数据路径或 config 变化时，应建立新发布并保留旧实现恢复，而不是绕过 DefinitionMismatch。

Local 串行、显式有界并行及嵌套图复用上述边界；本批没有增加循环、reducer、逐记录流式 Workflow 或跨 Worker 接管。真实外部服务的幂等期限、核验一致性、取消和资源隔离需要独立验证。
