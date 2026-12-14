# 游标记录流

`RecordStreamPolicy` 在 Local 和 Temporal 中运行有界的 Source → Operator → Sink。Source 按游标读取一页，Operator 逐条转换，Sink 接收转换后的记录。页内可以并发处理，快记录可以先进入 Sink。执行器采纳整页的原始 Sink 回执并结算子 Run 后，才会读取下一页。

## 无模型运行

```python
import asyncio

from relf_agent import (
    LocalEngine, NodeExecutorRegistry, NodeExecutorSpec, RecordStreamPolicy,
    RecordValueOperator, Runtime, SequenceRecordSource, SQLiteStore, StreamRecord,
    ToolRegistry,
)


async def main():
    nodes = NodeExecutorRegistry()
    nodes.register(
        NodeExecutorSpec("records", "Read a page of orders", "read_only"),
        SequenceRecordSource([StreamRecord("order-1", {"amount": 12}), StreamRecord("order-2", {"amount": 18})]),
    )
    nodes.register(NodeExecutorSpec("value", "Return record value", "read_only"), RecordValueOperator())
    policy = RecordStreamPolicy(page_size=1, max_pages=4)
    definition = policy.workflow("orders", nodes, source="records", operator="value", sink="value")
    engine = LocalEngine(
        SQLiteStore("record-stream.sqlite"), providers={}, tools=ToolRegistry(),
        workflow_executors=nodes, planners={"record-stream": policy},
        plan_verifiers={"record-stream": policy},
    )
    async with Runtime(engine, owned=True) as host:
        result = await host.create_agent(definition).run({}, command_id="orders-001", budget=8)
        print(result.snapshot.result)


asyncio.run(main())
```

预期结果为 `{"pages": 2, "records": 2, "closed": true, "next_cursor": null}`。这个例子使用只读 Sink 反射结果。业务应用可以注册自己的持久 Sink，按实际效果设置 `effect` 和审批，并使用原 Action 回执。

## 替换组件与恢复

三种组件都实现现有 `NodeExecutor` 的 `async execute(input, config, context)` 与版本化 `identity`。注册表和客户端沿用已有生命周期。Temporal 将同一注册表和策略交给 `TemporalRuntime`，以该 Runtime 的 `orchestration_release` 构造客户端并注册 Worker。业务写必须符合 Temporal 受管理节点的 EffectJournal 契约。[Local 节点](managed-async-nodes.md) · [Temporal 节点](temporal-managed-nodes.md)

| 组件 | 输入 | 输出 |
| --- | --- | --- |
| Source | `cursor`、`limit` 和调用方 `parameters` | `RecordPage` 的 JSON，含 `records` 和 `next_cursor`。空页须关闭来源。 |
| Operator | `{"id": ..., "value": ...}` | 转换后的 JSON 值，原记录 ID 由 Workflow 保留。 |
| Sink | 原记录 ID 和转换值，`context.effect_key` 提供本 Run 的稳定动作身份。 | 原持久结果或回执，按节点的实际效果类别采纳。 |

- Source 和 Operator 必须声明为只读。`max_concurrency` 限制同一 Run 中活跃的子任务，`page_size` 限制一页的记录数。每页最多 32 条且编码后最多 32 KiB。`max_pages` 最多 16，页数和页大小还受最多 256 个子步骤的原额度限制。
- Stream 接受 `{"cursor": ..., "parameters": {...}}`，从头读取时可传 `{}`。若结果 `closed=false`，配置 `max_windows` 可在原根 Run 内自动续接。达到本次窗口上限后，可由宿主用 `next_cursor` 继续，也可用下文的续接入口自动提交下一根 Run。跨 Run 的业务去重应使用来源身份与记录 ID，稳定 Action 键的范围是原 Run。
- 审批、未知写效果或下游失败会阻止下一页派发。原成功回执留在执行存储或 History 中；重连后仍使用原子 Run 和 Action。已开始的操作按原取消契约处理，已确认的业务效果保留。生成的流式 DAG 固定其分页和回执关系，外部 Plan 补丁会被拒绝。
- Profile 中 `planners` 和 `plan_verifiers` 选择 `record-stream` 并使用同一份 `page_size`、`max_pages` 配置。`workflow_executors` 的 `record-sequence` 工厂接受 `{"records":[{"id":"order-1","value":12}]}`，注册 `records` 和 `value` 两个只读节点。第三方来源和 Sink 沿用原组件工厂。

持续推送通道属于独立能力。固定数据分区也可以由同一根 Run 并发调度。消息消费者组的确认与重放见[交接指南](remote-handoff.md)。

对于持续发布到 Broker 的业务记录，可使用[持续消息消费](remote-handoff.md#持续消费消息)，
把每条投递交给固定的 Agent 或 Workflow。消费组负责接收与确认，具体的记录
处理、审批和效果核验继续由原 Run 执行。

本地源码定向回归 339 项通过。隔离诊断 wheel 通过 133 项同类用例和 1 项独立 Worker 进程重启用例，无模型示例与 3 份旧 History 回放通过。写效果核验覆盖 Local，Temporal 记录流用例采用只读 Sink 验证审批、取消与 Worker 切换。

## 每条记录使用多阶段 Operator

设置 `RecordStreamPolicy(operator_graphs=True)` 后，`workflow(..., operator=...)`
可接收已有的 `GraphWorkflowSpec`。下面假定已在同一 `NodeExecutorRegistry`
注册 `normalize`、`validate`、`records` 和 `orders`。

```python
from relf_agent import GraphNode, GraphWorkflowSpec, InputMap, RecordStreamPolicy, ValueRef

record_id = ValueRef(path=("id",))
operator = GraphWorkflowSpec(
    "prepare-order",
    [
        GraphNode("normalize", executor="normalize"),
        GraphNode(
            "validate",
            executor="validate",
            depends_on=("normalize",),
            input=InputMap({"id": record_id, "value": ValueRef("normalize")}),
        ),
    ],
    output=InputMap({"id": record_id, "value": ValueRef("validate")}),
)
policy = RecordStreamPolicy(page_size=2, operator_graphs=True)
definition = policy.workflow("orders", nodes, source="records", operator=operator, sink="orders")
```

每条记录有独立的 Operator 图输入。各阶段可各自声明配置、依赖和 Schema，
并使用已注册的只读 executor。输出必须直接引用原输入中的 `id`，将处理结果
放入 `value`。Sink 使用原记录 ID 接收结果，上一页等待全部 Sink 回执结算
后才推进游标。

Operator 图的子额度按各阶段标记的成本合计预留。页、窗口与阶段数量一并
接受 Run 树上限检查。Profile 的 `planners` 和 `plan_verifiers` 中均在
`record-stream` 配置设置 `operator_graphs = true`，由启用该能力的 Release
和 Worker 负责。恢复既有任务时使用其原 Release。
[验收记录](../architecture/reviews/2026-12-02-record-operator-graph.md)

### PostgreSQL 已写入后的 Worker 恢复

PostgreSQL Sink 的记录写入与 Temporal 的处理器结束凭据分别确认。若 Worker
在数据库提交后退出，可以通过原 Action 查询确认已写入的记录。处理器退出
尚未得到执行权威确认时，原 Run 保留执行义务与额度，游标留在原窗口。

若处理器结束凭据和写入回执已持久化，替换 Worker 可用原 Action 核验并
结算该窗口，从已采纳的 Redis 游标开始下一窗口。多阶段 Operator 的已完成
结果继续复用。业务应以 Scope、projection 和原记录 ID 核对数据库记录，
并通过原 Run 的诊断检查退出责任。[故障窗口验收](../architecture/reviews/2026-12-02-record-operator-write-recovery.md)

## 在原 Run 自动续接窗口

设置 `RecordStreamPolicy(page_size=1, max_pages=1, max_windows=4)` 可让一次提交连续处理最多四个窗口。仍使用同一份 `RecordStreamPolicy` 注册 Planner 和 Verifier，也可以在两处 Profile 配置中添加 `max_windows = 4`。上面的无模型示例只需替换策略和预算。

```python
policy = RecordStreamPolicy(page_size=1, max_pages=1, max_windows=4)
definition = policy.workflow("orders", nodes, source="records", operator="value", sink="value")
budget = definition.child_budget * policy.max_windows
```

一次提交获得一个根 RunRef。根 Run 顺序执行子窗口，每个窗口沿用既有的并发、检查点、审批和效果核验。上一窗口的原 Sink 已结算后，执行权威才以该窗口的游标派发下一个子 Run。重连时使用原根 RunRef。待审批或待核验仍由原 Action 负责。根取消沿原关系传到子窗口并阻止后续窗口派发。

父 Run 固定原输入参数、来源配置和执行版本，并将已采纳的游标和记录 ID 摘要传给后续窗口。来源若返回旧记录或已访问的游标，当前页会在写入派发前失败。第一窗口、后续窗口及其摘要都可从原子 Run 诊断或 History 核对。

示例的根结果为 `{"windows": 2, "pages": 2, "records": 2, "closed": true, "next_cursor": null}`。达到窗口上限时，`closed=false` 并返回最后已结算的游标。每窗口预留该窗口中最多子步骤的额度，按实际消费结算。预算不足会在下一窗口派发前失败。每次提交最多声明 32 个窗口，受现有子步骤和整棵 Run 树的上限约束。省略 `max_windows` 时，使用原单窗口定义、身份和结果。

新根 Run 可以从提供的有效游标继续，跨根 Run 的已确认记录仍依赖来源顺序和业务层去重。Redis 固定快照和 PostgreSQL Sink 可维持这条链路的稳定记录身份。

本机 Redis 8.8.0、PostgreSQL 16.16 和 Temporal Server 1.32.0／SDK 1.37.0 验收中，源码定向回归 110 项通过，隔离诊断 wheel 43 项通过。覆盖预算与窗口上限、SQLite 重开、取消和重复游标／记录 ID。真实服务用例在第一窗口的 PostgreSQL 写入提交后丢失响应，更换 Worker 再通过原 Action 回执核验，确认第二窗口从已结算的游标继续。回放了当次根 Run、子窗口和原写入 History。隔离包另通过无模型示例和 3 份存档 History 回放。

## 调度独立分区

`PartitionedRecordStreamPolicy` 将固定的命名分区交给同一根 Run。每个分区都是原 `RecordStreamPolicy.workflow`，可以有不同的 Source、Operator 和 Sink，也可以开启各自的自动窗口续接。

```python
from relf_agent import PartitionedRecordStreamPolicy, RecordStreamPolicy

stream = RecordStreamPolicy(page_size=1, max_pages=1, max_windows=4)
partitioned = PartitionedRecordStreamPolicy(max_concurrency=2)
partitions = {
    name: stream.workflow(name, nodes, source=source, operator="value", sink=sink)
    for name, source, sink in [
        ("east", "east-orders", "east-ledger"),
        ("west", "west-orders", "west-ledger"),
    ]
}
definition = partitioned.workflow("regional-orders", partitions)
policies = {"record-stream": stream, "partitioned-record-stream": partitioned}
budget = definition.child_budget * len(partitions)
```

LocalEngine 和 TemporalRuntime 的 `planners`、`plan_verifiers` 都使用 `policies`。Profile 的这两处选择 `partitioned-record-stream`，在同一配置中提供 `max_concurrency` 和 `stream = { page_size = 1, max_pages = 1, max_windows = 4 }`，工厂会装配两套策略。

输入 `{}` 运行全部分区，也可以用 `{"partitions": {"west": {"cursor": "...", "parameters": {}}}}` 仅运行选定分区。根结果包含 `closed`、总页数、总记录数和按分区保存的游标检查点。达到窗口上限后，可在新根 Run 中只提交未关闭分区的游标和原参数。正在运行的批次使用原 RunRef 重连。

一个分区等待审批或核验时仍占自己的并发槽，其余分区可继续使用可用槽位。根 Run 在所选分区全部结算后才汇总。根 Run 的取消沿原父子关系传递到各分区。已确认的效果和待完成的核验保留在原 Action。分区定义最多 32 个，同时受现有执行深度、树大小和并发上限约束。

宿主负责声明互不重叠的数据分区。多个 Redis 快照可以各自固定 Stream key 和结束水位。如果分区中的记录 ID 可重合，则使用独立的 PostgreSQL projection 或将分区纳入业务键。

在本机 Redis 8.8.0、PostgreSQL 16.16 和 Temporal Server 1.32.0／SDK 1.37.0 下，源码回归 100 项通过，独立的多窗口组合用例通过。隔离诊断 wheel 39 项通过，另有 3 份存档 History 回放通过。验收覆盖 SQLite 重开、取消、只续接选定分区、Profile 装配和真实 Worker 更换。多窗口用例中，一个分区等待审批时另一个分区提交了两个窗口，替换 Worker 后从原审批恢复。首轮 Profile 失败记录保留，修正校验器后复验通过。

## 跨根 Run 续接

`RecordStreamContinuation` 通过原 Agent 提交一系列根 Run。它接收普通记录流或固定分区定义，借用持久 Inbox 保存批次身份、原 RunRef 和已结算游标。单机可用 SQLiteInbox，跨宿主使用同一 Scope 下的共享 PostgresInbox。以下代码假定已构造 `host` 和 `definition`。

```python
from relf_agent import RecordStreamContinuation, SQLiteInbox

with SQLiteInbox("orders-continuation.sqlite") as inbox:
    series = RecordStreamContinuation(
        host.create_agent(definition),
        inbox,
        series_id="orders-2026-12-01",
        input={},
        budget=64,
    )
    batch = await series.run(start=0, max_batches=4, wait_timeout=10)
    print(batch.index, batch.ref, batch.snapshot.state, batch.next_index)
```

`advance(index)` 提交或重连一个批次，索引从零开始。`run()` 在同一次调用中自动推进已经结算的批次，每次调用可设置 1 至 32 个批次。若观察遇到审批、核验、失败、取消或超时，返回当前批次。等原 Run 完成控制后，从同一 `index` 重新调用；若 `next_index` 已给出，可以从该索引继续。各批次预算独立，宿主可重复调用，也可以交给下文的后台调度器。最后一个批次的结果按原 Workflow 格式返回。

批次先固定输入和命令 ID，再由原 Agent 提交。提交后回执写入中断时，重试找回原 Run。已结算的游标独立保存，后继批次使用这一回执。并发续接同一索引复用同一 Run。固定分区只把未关闭的分区及原参数带入下一批次，已经使用的分区游标会拒绝再次派发。

重启时沿用同一 `series_id`、初始输入、预算、Scope、执行权威与 Release。版本变更时可另建一条序列，并从业务方核对过的游标开始。Inbox 保留批次和游标记录至整个序列收尾，容量由存储后端管理。跨根 Run 的外部写入仍应使用业务记录 ID 或下游提供的幂等键。

本机 Redis 8.8.0、PostgreSQL 16.16、Temporal Server 1.32.0／SDK 1.37.0 下，源码定向服务回归 87 项通过，SDK 回归 44 项通过，隔离诊断 wheel 37 项通过。验证覆盖回执写入前中断、并发续接、原审批、替换 Worker、跨批次重复游标、Release 变化及只推进未关闭分区。隔离包另通过续接示例和 3 份存档 History 回放。

## 在后台调度固定序列

`RecordStreamScheduler` 并发服务宿主注册的固定序列。每个序列继续使用自己的 Agent、Runtime 和 Inbox。启动时，调度器从已结算的持久检查点定位当前批次，不需要维护服务器内存里的批次号。已关闭的序列可以直接凭最后的持久检查点确认完成。

```python
from relf_agent import RecordStreamScheduler

scheduler = RecordStreamScheduler(
    {"orders": orders_series, "inventory": inventory_series},
    max_concurrency=2,
    poll_interval=1.0,
    operation_seconds=60,
)

# stop_event 由宿主创建，并接到自己的关闭信号。
results = await scheduler.run(stop_event=stop_event)
```

`max_concurrency` 限制同时进行的调度操作。审批或核验期间，调度器按间隔观察原 Run 并让出调度槽。恢复只在接入原批次时发出，后续轮询只观察和保存已结算游标。业务 Run 的容量继续由各自的执行权威管理。异步调度操作受 `operation_seconds` 约束，同步存储仍使用适配器自身的 I/O 超时。发生异常时，该序列进入 `error`，其他序列可继续。`status()` 返回宿主最近观察到的批次索引、RunRef、Run 状态和错误码。

宿主设定 `stop_event` 后，调度器停止接收新的操作，并等待在途操作结束。取消调度任务也保留已经提交的业务 Run。待调度退出后，宿主再按既有关闭策略处理 Runtime 与 Inbox。批次失败或取消后，调度器报告原 Run 状态，交给宿主决定后续处置。

`position()` 可独立读取序列位置，`observe(index)` 仅观察已登记的批次并保存其已结算游标。跨宿主替换时，重新装配同一执行权威、Release 和共享 PostgresInbox。并发操作仍由原提交身份去重。

本机 PostgreSQL 16.16、Temporal Server 1.32.0／SDK 1.37.0 及 Redis 8.8.0 相关回归中，源码 86 项通过，隔离诊断 wheel 32 项通过。覆盖第二批暂停时重启、原审批、已完成序列从检查点恢复、观察超时、宿主停止与取消调度任务。真实 Worker 替换后仅接入原 Run 一次，轮询期间没有重复发出恢复指令。隔离包另通过调度示例和 3 份存档 History 回放。

## 在调度期间更新分区目录

当分区随业务配置变化时，使用 `catalog=` 让同一个调度器定期读取完整目录。
下面的目录先登记订单序列，再增加库存序列。两条序列各自使用原先装配的
Agent、Inbox 和 `series_id`。

```python
from relf_agent import InMemoryRecordStreamCatalog, RecordStreamScheduler

catalog = InMemoryRecordStreamCatalog({"orders": orders_series})
scheduler = RecordStreamScheduler(catalog=catalog, max_concurrency=2)

# 当宿主确认新的分区配置时，提交整份目录。
current = await catalog.snapshot()
catalog.replace(
    {"orders": orders_series, "inventory": inventory_series},
    expected_revision=current.revision,
)
```

启动方式与固定序列相同，目录模式监听到宿主设置 `stop_event` 才退出，
因此可以从空目录开始。目录最多同时登记 64 条序列。同一个持久序列在一份
快照中对应一个名称，调度器沿用相同的操作并发和超时设置。

移除条目后，调度器等在途调度操作结束，并停止接收该条目的下一次操作。
原 Run 仍可用 RunRef 审批、查询和恢复。排空后条目从 `status()` 消失。
再次登记原序列时，读取已有检查点并接入原批次。保留中的条目继续引用同一个
`RecordStreamContinuation` 实例。更换定义时，先从目录移除原条目并等待排空，
再登记新序列。需要沿用旧游标时，由业务方核对后将它用作新序列的初始输入。

自定义目录实现异步 `snapshot()` 并返回 `RecordStreamCatalogSnapshot`。
目录版本单调递增，同一版本返回原成员。读目录失败或观察到版本回退时，调度器
排空操作并将错误返回宿主。宿主可以更换目录存储并继续使用原 Inbox 回执。
本接口负责宿主调度成员变化。多个宿主可进一步使用共享租约接管同一序列。

### 使用 PostgreSQL 租约接管原批次

运行同一目录的宿主使用同一个 PostgreSQL 租约表和共享 Inbox。每条序列在
所有宿主上沿用同一 Scope、`series_id`、Release 和初始输入。

```python
from relf_agent import PostgresRecordStreamLeaseStore, RecordStreamScheduler

async with await PostgresRecordStreamLeaseStore.connect(dsn) as leases:
    await leases.initialize()
    scheduler = RecordStreamScheduler(
        catalog=catalog,
        lease_store=leases,
        lease_seconds=90,
        operation_seconds=60,
        poll_interval=1,
    )
    await scheduler.run(stop_event=stop_event)
```

管理员可以提前建表，运行宿主随后用 `initialize(create=False)` 绑定既有表。
租期必须大于单次操作上限与轮询间隔之和。PostgreSQL 的时钟判定到期，接管者
获得新的持有令牌。未获得租约的序列报告 `waiting_lease`。所有者在调度操作
前续租，在新批次提交、恢复调用和写入 Inbox 回执前检查持有令牌。
正常退场等在途操作收尾后释放租约。宿主意外退出时，备用宿主在租期到期后
从共享 Inbox 重查原命令、RunRef 和游标。

租约用于协调启用了同一租约端口的调度器。已发送的 RPC 继续由原 Run 命令去重
和业务效果协议处理。Inbox、Temporal 与 PostgreSQL 租约各自提交，原 Run
保留实际审批和效果核验。宿主可以用实现四项异步租约操作的适配器替换 PostgreSQL。
目录仍由宿主选择。多个宿主共享同一份目录时，可进一步按容量分配序列。

### 按宿主容量分配记录流

让组内宿主读取同一份版本化目录，并共用 PostgreSQL 成员表、租约表和 Inbox。
每个宿主提供唯一的 `member_id`，同一组使用相同的 Scope 与 `group_id`。

```python
from relf_agent import (
    BalancedRecordStreamScheduler,
    PostgresRecordStreamLeaseStore,
    PostgresRecordStreamMembershipStore,
)

async with (
    await PostgresRecordStreamMembershipStore.connect(dsn) as members,
    await PostgresRecordStreamLeaseStore.connect(dsn) as leases,
):
    await members.initialize()
    await leases.initialize()
    scheduler = BalancedRecordStreamScheduler(
        catalog, scope=scope, group_id="orders", member_id="worker-a",
        membership_store=members, lease_store=leases,
        max_partitions=8, max_concurrency=4, membership_seconds=90,
    )
    await scheduler.run(stop_event=stop_event)
```

`max_partitions` 是宿主可承接的序列数上限，同时决定它按比例取得的配额。
`max_concurrency` 限制该宿主同时执行的调度操作。分配按配额和稳定哈希计算。
目录超过总容量时，`placement().unassigned` 列出等待容量的序列。完成的序列
在目录移除前仍占配额。

成员加入、主动退出或租期到期都会触发重新分配。宿主观察到新分配后排空退出
分区的在途操作，接任宿主取得分区租约后从原批次继续。已提交的 Run、审批和游标
仍由原执行后端及 Inbox 保存。当前分配通过 `placement()` 读取。

共享成员表持久保存该组的最高目录版本及摘要。旧目录报告
`caught_up=False`，等待收到新版本。同一版本出现不同定义时会报错。
宿主重启时，目录适配器应装载已发布的版本。内存目录可用
`InMemoryRecordStreamCatalog(series, revision=published_revision)` 恢复已知版本。
生产部署可预建成员表，再用 `initialize(create=False)` 绑定。
宿主容量也可在运行期调整。Broker 级再均衡按各消息适配器的契约验收。

### 运行中调整容量与排空

宿主可以用 `scheduler.set_partition_limit(n)` 调整当前分区上限，范围为 0 到
该宿主配置的 `max_partitions`。下一次心跳发布新容量。设为 0 时，宿主继续
登记成员身份，调度器排空在途操作并释放原分区租约。组内容量不足时，
`placement().unassigned` 列出待分配分区。接任宿主沿原 RunRef 审批和恢复。

需要根据实时指标调节时，为 `BalancedRecordStreamScheduler` 提供无参数的
异步 `load_probe`，返回归一化到 0 至 1 的宿主压力。下面用宿主已有的指标
采集器，并选择阈值与调整间隔。

```python
from relf_agent import RecordStreamLoadPolicy

async def load_probe():
    return await metrics.normalized_host_pressure()

load_policy = RecordStreamLoadPolicy(
    high=0.85,
    low=0.60,
    consecutive_samples=3,
    cooldown_seconds=10,
    min_partitions=1,
)
# 构造 BalancedRecordStreamScheduler 时传入 load_probe=load_probe、
# load_policy=load_policy。
```

连续样本到达高阈值时减一个分区，到达低阈值时加一个分区。调整后进入冷却期。
探针出错、超时或返回无效采样时，沿用最近的自适应容量。
当前有效容量取人工上限与自适应容量中较小的值。`capacity_status()` 提供本机
的限制及采样状态，`placement().members` 提供已发布的成员容量。

排空会向共享成员目录发布容量 0。先将同一组内的调度器升级到支持容量 0 的
版本，再启用排空。替换成员存储时也应支持这一状态。

## 读取 Redis，写入 PostgreSQL

`RedisRecordSource` 以选定的 Redis Stream 和固定 `end_id` 作为有界来源。用 `XREVRANGE stream + - COUNT 1` 获取当前尾部 ID，或由应用指定已经确认的业务水位。默认从每条记录的 `value` 字段解码 JSON，使用 Redis Stream ID 作为 `StreamRecord.id`。后续窗口沿用原来源、Scope 和结束 ID。启用自动续接时由父 Run 传递已结算游标，手动续接时提交上一个窗口返回的 `next_cursor`。[Redis XRANGE](https://redis.io/docs/latest/commands/xrange/)

消费期间保留快照区间内的记录。连接器会检查游标锚点，以及最后一页的固定结束 ID。区间中间的记录保留依赖来源管理。应用开启新的快照时，选择适用于新范围的游标，消费者组与 `XACK` 使用独立的消息交接接口。

`PostgresRecordSink` 使用 `Scope`、`projection` 和记录 ID 唯一定位业务记录。重复处理相同内容时返回同一份回执，复用 ID 写不同内容会报冲突并保留首个值。回执可通过 `reconcile` 重新查询。为不同的数据来源或变换版本选择相应的 `projection`。[PostgreSQL INSERT](https://www.postgresql.org/docs/16/sql-insert.html)

SDK 用户可以直接注册两个连接器。Redis 可借用 async client，或使用 `RedisRecordSource.from_url` 创建 owned client。PostgreSQL 在注册前执行 `await sink.initialize()` 创建并绑定表，或执行 `await sink.initialize(create=False)` 绑定现有表。Temporal 的 `PostgresEffectJournal` 保留原动作提交证据，`PostgresRecordSink` 保存应用记录。

现有 Profile 的 `planners` 和 `plan_verifiers` 继续选择 `record-stream`。工作流节点可交由异步装配工厂创建，连接地址从环境读取。

```toml
[profiles.components.workflow_executors]
adapter = "redis-postgres-records"

[profiles.components.workflow_executors.config.redis]
url_env = "ORDERS_REDIS_URL"
backend_id = "orders-redis"
stream_key = "orders"
end_id = "1740000000000-2"

[profiles.components.workflow_executors.config.postgres]
dsn_env = "ORDERS_POSTGRES_DSN"
backend_id = "orders-postgres"
projection = "orders-v1"
initialize = true
```

用 `RuntimeBuilder.abuild` 或 `TemporalRuntimeBuilder.abuild` 装配。工作流选择 `source="redis-records"`、`operator="value"` 和 `sink="postgres-records"`。写入默认需要审批。`initialize=true` 适用于初次建表，已有表可用默认的绑定模式。

在本机 Redis 8.8.0、PostgreSQL 16.16 和 Temporal Server 1.32.0／SDK 1.37.0 下，源码定向回归 117 项通过，隔离诊断 wheel 84 项通过。实际验证覆盖窗口续接、独立 Run 去重、提交后响应丢失、Worker 与 PostgreSQL 连接更换、原动作核验和 History 回放。隔离 wheel 另通过 Profile 示例解析与 3 份旧 History 回放。

对于 RedisStreamsBus 上不断到达的业务消息，可通过 [Workflow 消费入口](remote-handoff.md#消费消息并等待业务成功) 启动原 Agent 或 Workflow。Group 的待确认容量提供背压，业务完成后确认。这条路径使用消费者组，固定快照来源继续使用 Redis 游标。
