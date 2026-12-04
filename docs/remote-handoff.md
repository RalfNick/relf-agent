# Message transport and A2A — dev16

Transport hands commands to an execution authority. It does not run a second
scheduler, own Run state or turn LocalEngine into a distributed engine.
Public `MessageBus` has an `InMemoryMessageBus` default and optional
`RedisStreamsBus`. Inbox/AsyncInbox, Outbox/AsyncOutbox and CommandAdapter are
structural ports: custom composition works without subclassing default adapters.
SQLiteInbox/SQLiteOutbox persist local handoff receipts independently of Run data.
PostgresInbox/PostgresOutbox supply shared native async handoff with atomic capacity
and immutable completion; see [async handoff and service setup](async-handoff.md).

```python
from relf_agent import (
    AgentSpec,
    Scope,
    MessageEnvelope,
    InMemoryMessageBus,
    SQLiteInbox,
    LocalCommandAdapter,
    EngineCommandDispatcher,
    consume_delivery,
)


async def accept_one(engine):
    scope = engine.scope
    bus = InMemoryMessageBus()
    inbox = SQLiteInbox("handoff.sqlite")
    try:
        dispatcher = EngineCommandDispatcher(
            LocalCommandAdapter(engine), specs={"answer": AgentSpec("answer", "Answer the task")}
        )
        await bus.ensure_group(scope, "commands", "workers")
        message = MessageEnvelope(
            "request-1", "commands", {"kind": "submit", "spec": "answer", "input": "hello"}
        )
        await bus.publish(scope, message)
        deliveries = await bus.receive(scope, "commands", "workers", "worker-1")
        return await consume_delivery(
            bus, inbox, dispatcher, scope, "commands", "workers", deliveries[0]
        )
    finally:
        inbox.close()
        await bus.aclose()
```

The dispatcher resolves a host-owned spec alias, keeps `message_id` as the
engine command ID and accepts submit/approve/cancel/reconcile. LocalCommandAdapter
bridges sync controls; AsyncCommandAdapter bridges native async authorities such
as Temporal. It never calls `drive`. The host schedules execution on its authority.
Scope is trusted host input and must match the bound adapter; a payload cannot
select another principal or import Python code.

Inbox acceptance precedes engine control, and durable completion precedes ack.
A crash after engine acceptance replays that command to recover the original
receipt. Outbox commits enqueue before publication and publication evidence after
the broker reply. Redelivery preserves identity; changed content conflicts.
Lazy/non-None completion is refused and leaves delivery pending. Custom adapters
must provide these same durable/atomic guarantees; method presence alone is not
proof of conformance.

## Redis Streams

Install `relf-agent[redis]` and connect with
`await RedisStreamsBus.connect(url, backend_id="my-mq-v1")`. The caller owns clients
passed directly unless `owns_client=True`; close failures retain a retry path.
Groups, pending entries, bounded idle claims, owner-checked ack and atomic publish
dedup use real Redis. Scope/topic bindings isolate messages. This implementation
uses bounded XPENDING/XCLAIM recovery. It retains dedup/receipt entries and refuses
new work at capacity; it does not silently trim pending entries. Retention,
compaction, general broker adapters and Redis failover/Cluster certification remain
future work. Sharing a SQLite handoff file across hosts is not a deployment option;
use PostgresInbox/PostgresOutbox or a conforming shared durable implementation for that topology.

## 消费消息并等待业务成功

`WorkflowMessageConsumer` 将一条消息交给预先绑定的 Agent 或 Workflow，输入为 `{"id": message_id, "value": payload}`。Inbox 先保存接收意图，再保存原 `RunRef`。消费者重连后沿该引用继续；提交和保存引用之间发生中断时，通过稳定命令 ID 找回原 Run。换 Worker 或消费进程时继续使用原执行权威和同一个 Inbox。

只有权威 Run 成功、执行已停止且无未结算的效果，消费者才请求确认这条消息。待审批、待核验、失败和已取消的消息保留在 Pending Entries List（PEL）。`acknowledged` 表示本次确认收到 Broker 的成功回执。确认响应丢失后可以安全重试；已确认或已被其他消费者接管的消息会返回 `False`。

```python
from relf_agent import WorkflowMessageConsumer


async def receive_orders(host, definition, bus, inbox, consumer_name):
    await bus.ensure_group(host.scope, "orders", "orders-workers")
    consumer = WorkflowMessageConsumer(
        bus, inbox, host.create_agent(definition), topic="orders", group="orders-workers",
        budget=4,
    )
    return await consumer.poll(
        consumer_name, limit=2, max_pending=4, min_idle_ms=30000, wait_timeout=3,
    )
```

`poll` 优先接管符合 idle 条件的原投递。取新消息时，`BoundedMessageBus.receive_bounded` 原子检查整组未确认数，再使用剩余容量接收。Redis 通过同一 Lua 脚本执行两步，内存实现使用同一把锁。每个 Worker 使用独立的 `consumer_name`，同一组沿用统一的 `max_pending`，并从有界接口取新消息。返回待办后，宿主可凭 `result.ref` 批准或核验原 Run，再用 `consume(result.delivery)` 检查并确认。跨宿主使用 `RedisStreamsBus` 和 `PostgresInbox`；应用继续拥有两者的生命周期。[Redis XPENDING](https://redis.io/docs/latest/commands/xpending/) · [XREADGROUP](https://redis.io/docs/latest/commands/xreadgroup/) · [脚本原子性](https://redis.io/docs/latest/develop/programmability/eval-intro/)

Inbox 回执表示原 Run 已绑定。PEL 是仍待确认投递的查询依据。`consume_delivery` 继续提供提交回执确认，适用于控制消息。业务消费通过 `WorkflowMessageConsumer` 明确选择成功确认。失败消息交给宿主显式处置。

本机 Redis 8.8.0、PostgreSQL 16.16 和 Temporal Server 1.32.0／SDK 1.37.0 验收中，源码定向回归 111 项通过，隔离 wheel 45 项通过。覆盖并发容量、Inbox 记录前中断、SQLite 重开、取消未确认、Temporal Worker 更换、真实 Sink 写入、Broker 确认响应丢失和原 History 回放。安装示例和 3 份旧 History 同样通过。

## 持续消费消息

`WorkflowConsumerService` 为固定路由接收持续到达的消息。每条投递仍由
`WorkflowMessageConsumer` 通过持久 Inbox 绑定到原 Run，应用负责 Broker、
Inbox、Runtime 和服务的生命周期。

```python
from relf_agent import WorkflowConsumerService, WorkflowMessageConsumer


async def serve_orders(host, definition, bus, inbox, consumer_name, stop_event):
    await bus.ensure_group(host.scope, "orders", "orders-workers")
    route = WorkflowMessageConsumer(
        bus, inbox, host.create_agent(definition), topic="orders", group="orders-workers",
        budget=4,
    )
    service = WorkflowConsumerService(
        route, consumer_name, limit=2, max_pending=4, poll_interval=0.25,
    )
    return await service.run(stop_event=stop_event)
```

`limit` 限制每个服务同时跟踪的投递数，`max_pending` 限制整个消费组新接收
后的未确认数。内存和 Redis 适配器通过 `claim_excluding` 跳过已跟踪的 ID，
在可用额度内接管失联投递。自定义 Broker 可实现同名异步方法，按相同
`claim` 契约增加 `exclude` 参数，排除这些 ID 后再领取至多 `limit` 条。
未提供此方法时使用原 `claim` 入口。

审批或核验期间服务观察原 Run，已跟踪投递的轮询不发出恢复命令。替换
消费者通过原 Inbox 恢复持久回执，并在成功结算后确认其已领取的投递。
宿主手动跟踪时也可调用 `route.observe(delivery)`，沿原回执观察并尝试确认。

设置 `stop_event` 后，服务完成在途操作并退出。已有投递可由替换消费者
用各自的 `consumer_name` 按 `min_idle_ms` 接管。失败或取消的业务
Run 默认返回 `needs_attention` 并保留其投递，供宿主显式处置。单次异步操作
超过 `operation_seconds` 会返回 `error`，可按原 Broker 和 Inbox 状态重连。
`status()` 返回当前调用中的待处理投递、原 RunRef、最后观测状态与本次
收到的确认数。[验收记录](../architecture/reviews/2026-12-02-workflow-consumer-service.md)

### 观察期间维持投递所有权

设置正数 `min_idle_ms` 时，使用内存或 Redis Broker 的服务会按其三分之一
的间隔尝试批量续租。续租任务独立运行，覆盖待审批、待核验以及正在进行
的异步查询。Broker 原子检查这些投递是否仍然归当前消费者，只有当前
所有者可刷新空闲时间。已转交的投递从旧服务的跟踪列表移除。

服务退出后停止续租。其他消费者达到 `min_idle_ms` 后可按原持久回执
接管。将 `min_idle_ms` 设为 0 使用立即接管模式。Broker 续租报错时服务
返回 `error`，已接纳 Run 和未确认投递可继续恢复。确认消息仍要求业务
成功结算和当前投递所有权。

内存与 Redis Broker 为每次领取提供新的 `Delivery.claim_generation`。
确认和续租校验当前消费者及领取代次。即使投递后来回到同名消费者，旧
`Delivery` 的确认仍返回 0，续租结果也会排除它。接管时使用新领取的
`Delivery`；Inbox、业务消息和 RunRef 延续原身份。Redis 使用 PEL 的
投递计数，无需迁移消息或回执。部署升级时应先退出同组旧消费者，再由
新版消费者领取积压，以便组内所有确认都使用代次检查。

自定义 Broker 可选实现异步 `renew(scope, topic, group, consumer,
deliveries=...)` 并返回成功续租的 Broker ID 元组。应用为每个运行中的
消费者分配不同名称，组内采用相同的空闲阈值。希望实现同一领取语义的
适配器可在返回的 `Delivery` 提供正整数代次，并在确认与续租时原子对比
该值。[续租验收](../architecture/reviews/2026-12-02-workflow-consumer-lease.md)

## Kafka 消费组接入

`KafkaWorkflowSource` 可将 Kafka 消费组分配的消息交给同一个
`WorkflowMessageConsumer`。安装候选包的 `kafka` extra，预先创建专用于该路由的
Kafka topic，并让同一组的实例共享 Scope、逻辑 topic、固定 Agent 定义、Inbox 及
执行权威。分布式宿主可使用 `PostgresInbox` 和 Temporal。发布端为每项业务提供
稳定的消息 ID，并用 `encode_kafka_workflow_message(scope, envelope)` 编码
`MessageEnvelope` 后发送至该 topic。

```python
from relf_agent import KafkaWorkflowSource, WorkflowConsumerService, WorkflowMessageConsumer


async def serve_kafka_orders(host, definition, inbox, bootstrap, consumer_name, stop_event):
    source = await KafkaWorkflowSource.connect(
        bootstrap,
        scope=host.scope,
        topic="orders",
        kafka_topic="ops-orders",
        group="ops-orders-workers",
        consumer=consumer_name,
        max_pending=4,
    )
    try:
        route = WorkflowMessageConsumer(
            source, inbox, host.create_agent(definition), topic="orders", group="ops-orders-workers",
        )
        return await WorkflowConsumerService(
            route, consumer_name, limit=2, max_pending=4, poll_interval=0.25,
        ).run(stop_event=stop_event)
    finally:
        await source.aclose()
```

Kafka 客户端关闭自动提交，并读取已提交的 Kafka 事务。每个分区最多有一条等待
业务确认的投递，组内上限因此由 topic 的分区数约束。调用方应把每个实例的
`max_pending` 设为相同上限，保证 topic 分区数不超过该值。`limit` 决定每个服务
并行观察的 Run 数。Kafka 持续轮询及处理分区分配，`min_idle_ms` 仅用于支持主动
领取的 Broker。发生再均衡时，原分区拥有者的旧投递失效，新的拥有者通过共享 Inbox
找回同一 Run。成功结算后，当前拥有者提交下一条消息的偏移。

格式错误、Scope 不符或超出分区上限时，服务返回错误状态。偏移确认中断时，
服务报告 `kafka_offset_commit_unconfirmed`。此时可读取 `source.unconfirmed_offset`
获取 `(partition, next_offset)`，用 Kafka 管理端查询该消费组实际已提交的偏移。
SDK 手动确认会抛出 `KafkaOffsetCommitUnconfirmed`，只包含分区编号和尝试提交的
偏移。关闭该 Source 后，使用同一路由和 Inbox 重连。Kafka 已提交的偏移负责确定
下一次交付位置，原 Inbox 负责恢复重复交付对应的 Run。失败或取消的 Run 会进入
`needs_attention` 并保留偏移。Kafka 入口
支持经典消费组的 PLAINTEXT 与 TLS（传入 `ssl_context`），Broker ACL 和保留策略由宿主配置。失败投递可接入下述 Kafka 发布端口。跨系统副作用去重继续依赖原 Action 和业务下游的
幂等能力；为可靠接管应让 Kafka 保留时间覆盖业务暂停和恢复窗口。

## 转移失败投递

宿主可以把已失败或已取消、且执行权威确认已结算的原投递转到单独的审阅主题。调用方沿用原 Inbox、Scope 和业务绑定，提供持久 Outbox 及目标主题。接管后使用新消费者领到的 `Delivery`。

```python
moved = await consumer.dead_letter(delivery, outbox=outbox, topic="orders-failed")
print(moved.ref.run_id, moved.broker_id, moved.acknowledged)
```

`SQLiteOutbox` 和 `PostgresOutbox` 提供 `flush_message(bus, scope, message)`。该方法先保存指定信封，发布取得 Broker ID 后再持久化回执。已结算的发布重试返回原回执。自定义 Outbox 可实现同一完全异步的方法。不同进程要使用同一个持久 Outbox 与支持稳定消息 ID 的同一个 Broker。相同原投递的目标主题一旦写入 Outbox，重试时改目标会产生冲突。已有 `flush()` 批量接口可继续独立使用。

原消息在发布回执已保存后才请求确认。发布中断时使用相同主题重试。原内存和 Redis Broker 按稳定消息 ID 去重，Kafka 的恢复规则见下文。已被接管或确认的原投递返回 `acknowledged=False`。Local 复用原 Run 树的结算检查，Temporal 使用 History 的停歇和核验证据。仍有未知效果或停止待证的 Run 保留在 PEL，直到原权威完成处理。

审阅信封含原消息对象、原消费组、RunRef 和终态。它受普通消息大小上限约束。封装超限时调用失败，来源投递保持待确认。宿主应将审阅主题的访问权限按原消息数据设置；失败转移沿用原 Run。宿主可在审阅后另行发起重放。

开发源码在本机 Redis 8.8.0、PostgreSQL 16.16 和 Temporal Server 1.32.0／SDK 1.37.0 上通过 243 项定向回归，另有 86 项 Local 编排回归通过。隔离安装的诊断 wheel 通过 62 项回归和 3 份存档 History 回放。覆盖发布响应丢失、Outbox 完成记录故障、接管后的旧投递确认、未知效果结算，以及 PostgreSQL 回执与 Temporal Worker 更换。首轮真实服务测试在取消终态出现后立即请求转移，因子任务尚未停歇被拒绝。失败记录保留，修正夹具等待条件后的复验沿用原超时。证据适用于开发源码和相应诊断包。

### 在持续消费中自动转移

可在部署时为 `WorkflowConsumerService` 配置目标主题和持久 Outbox。
原 Run 失败或取消后，服务等待执行与效果结算，再发布原失败信封并确认
源投递。仍待核验的投递占用原组容量。在其他槽位可用时，服务仍可处理
其他投递。

```python
service = WorkflowConsumerService(
    route,
    consumer_name,
    dead_letter_topic="orders-failed",
    dead_letter_outbox=outbox,
)
report = await service.run(stop_event=stop_event)
```

目标主题收到原消息、原 RunRef 和终态。发布或确认异常时服务返回
`error`。重新启动使用同一持久 Outbox 和目标主题，可沿原信封身份
恢复。报告的 `dead_lettered` 统计本次收到源确认的失败转移次数；
`acknowledged` 统计本次收到确认的成功任务。审阅后可另行选择受控重放。
[验收记录](../architecture/reviews/2026-12-02-workflow-auto-dead-letter.md)

## 受控重放失败投递

操作方审阅已发布的失败信封后，可以把它交给 `redrive`。调用方传入源消费者持有的 Inbox、Broker 和已记录失败信封的 Outbox。重放消费者可以绑定同一 Workflow，也可以绑定将要处理这次重放的修订版。第一个重放进入专用主题。重放再次失败时，先按原流程生成一条新的失败信封，再显式重放到同一专用主题和消费组。

```python
from relf_agent import WorkflowMessageConsumer

await bus.ensure_group(host.scope, "orders-retry", "orders-retry-workers")
retry = WorkflowMessageConsumer(
    bus, inbox, host.create_agent(definition),
    topic="orders-retry", group="orders-retry-workers", budget=4,
)

sent = await source.redrive(failed_message, outbox=outbox, target=retry)
deliveries = await retry.poll("retry-worker", wait_timeout=3)
```

`redrive` 核对 Outbox 中的完整失败信封及发布回执，并确认原 Run 已失败或已取消且结算。每份失败信封分配一个稳定的新投递 ID。Inbox 先登记目标组、执行权威、定义、预算、业务标识、原 Run 引用和投递摘要，Outbox 再发布投递。重复调用返回同一发布回执，改投递目标或篡改信封会被拒绝。自定义 Outbox 可实现 `published_message(scope, message)`，只读核对完整信封，返回已经持久化的 Broker ID、未发布时返回 `None`，同 ID 的内容不同则报告冲突。

重放消费者凭 Inbox 登记对 `workflow-redrive:` 前缀的消息校验路由和内容。专用主题在所有进程中使用同一个消费组与共享 Inbox。新 Run 沿用输入的 `id` 和 `value`，采用独立的 RunRef 和原有审批、预算、效果与恢复契约。操作方应先确认既有业务效果以及下游能按业务 ID 去重。如果业务依赖旧 Run 的 Action 幂等键，应由宿主决定对应的核验和补偿。

本机 Redis 8.8.0、PostgreSQL 16.16 和 Temporal Server 1.32.0／SDK 1.37.0 验证中，源码定向回归 245 项通过，隔离诊断 wheel 64 项通过，另有 3 份存档 History 回放通过。覆盖未完成的失败发布回执、信封篡改、重放目标冲突、重放再次失败、发布响应丢失及 Worker 更换。真实服务场景使用原业务 ID 写入 PostgreSQL，并回放原失败 Run 和新 Run 的 History。

### Kafka 失败转移与受控重放

使用 `KafkaWorkflowPublisher` 把逻辑主题固定到预建 Kafka 主题。将同一个
`publisher` 传给源消费路由和审阅后创建的重放路由，二者共享 Inbox。
每个路由继续用自己的 `KafkaWorkflowSource`、消费组和业务定义。用持久
Outbox 配置 `WorkflowConsumerService` 的失败转移，或调用 `dead_letter`。

```python
publisher = await KafkaWorkflowPublisher.connect(
    bootstrap, scope=host.scope,
    topics={"orders-failed": "ops-orders-failed", "orders-retry": "ops-orders-retry"},
)
source_route = WorkflowMessageConsumer(
    source, inbox, host.create_agent(definition),
    topic="orders", group="orders-workers", publisher=publisher,
)
service = WorkflowConsumerService(
    source_route, consumer_name,
    dead_letter_topic="orders-failed", dead_letter_outbox=outbox,
)
```

部署前确认失败审阅主题的 ACL 与原数据匹配。服务结束后由宿主
`await publisher.aclose()`。Kafka 发布收到 Broker 确认后才返回逻辑回执；
重连后再次发布同一信封会得到同一回执标识。Kafka 出现已写入但确认丢失的窗口时，
日志可能包含相同消息 ID 的多条记录。审阅端可按消息 ID 聚合，重放端通过
Inbox 让它们复用同一个重放 Run。源偏移只在 Outbox 完成后确认。
[Kafka 生产者文档](https://kafka.apache.org/42/configuration/producer-configs/)

Inbox 持久化失败发布及重放的目标绑定。恢复时沿用原逻辑主题、Kafka 集群和
物理主题；改路由会被拒绝。重放提交还校验发布目标与目标消费者实际读取的主题
一致。宿主须保留原物理主题及其记录。既有 Redis 与内存路由继续用其原 bus 接口。

## A2A polling subset

`A2AApplication` is a borrowed-resource ASGI app. The host supplies a native async
`authenticate(headers) -> Scope`, a synchronous `engine_for_scope(scope)` returning
the matching synchronous local or native async authority, a fixed spec, an Inbox and optional async wakeup.
It publishes an Agent Card and JSON-RPC `message/send`, `tasks/get`, `tasks/cancel`.
TaskControlBridge awaits completed controls, checks Scope and registered bindings
before/after calls, and rechecks before wakeup following Inbox I/O. The same app
can borrow TemporalEngine with a shared PostgresInbox. LocalA2AService provides
tracked local execution/shutdown and an installed a2a starter. The host supplies
remote resource lifetime; see [composition and ownership](async-handoff.md).

The protocol is pinned to [A2A 0.3.0](https://a2a-protocol.org/v0.3.0/specification/),
with text/data inputs and polling. The opt-in RELF event extension exposes
[resumable HTTP SSE](http-events.md#follow-a-run-with-server-sent-events). The Card declares the RALF message-receipt extension
`urn:ralf:a2a:message-receipts:v1`; `tasks/get` with `metadata.ralfMessageId` retrieves
a submission receipt after an uncertain HTTP reply. An absent receipt never proves
that no remote effect occurred. This is a tested protocol subset, not full A2A
conformance certification or enterprise identity management.

Native Agent hosts may also enable [inline image input](vision-inputs.md#通过-http-提交带图任务),
using the existing Task and message receipt.

`A2AClient` supports discover/send/get/cancel; `A2AClientPort` allows replacement.
Use `A2AToolSource(client)` through managed ToolSource registration with a host
ToolPolicy declaring `effect="queryable_write"`, `effect_key_argument="message_id"`
and `reconciler=source.reconcile`. This binds remote submission to the approved
Action's stable key. A timeout remains unknown; reconciliation only queries the
original receipt and never resubmits. Source/client ownership is explicit and
borrowed by default. Downstream business effects still need idempotency or evidence.

### 试跑可恢复的订单审批

在包含审批示例的 SDK 中，`relf init ./order-service --template a2a` 生成
可独立运行的项目。准备 `server` 可选依赖并在客户端和服务端设置同一个
本地 `RALF_A2A_TOKEN`。在生成的目录启动服务，按项目 README 提交订单、
查看 `prepare` 的[采纳检查点](http-run-controls.md#read-the-checkpoint-for-a-node-adoption)
和待审批目标。

```bash
python -m agent_app serve --approval-demo --db .ralf/approval.sqlite --port 8000
```

用同一数据库重启服务后从原 Task 读回待审批目标。审核后向原
`ownerTaskId` 提交明确的决定，重复同一条命令可取回原回执。订单写入
独立 SQLite 台账，查看 Task 的最终状态后可核对落盘结果。示例使用原生
图节点和 Python 工具，整个过程使用本机资源。

Real Redis process-death recovery, HTTP loopback discovery/dedup/cancel and custom
sync/async composition contracts are covered by tests. `relf-agent[server]` provides
an optional ASGI runner; no socket or network service starts on base import.
