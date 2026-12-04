# HTTP durable Run events

This opt-in RALF extension uses the existing A2A JSON-RPC endpoint. It reads the
selected authority's committed Run events. It never drives a Run, submits a business
cancel, opens another database or starts a background event producer.

The original event-only candidate is `dist/p3-events-20261016/ralf_agent-0.1.0.dev120-py3-none-any.whl`,
with `verification.json` and `SHA256SUMS` beside it. The frozen basic SDK wheel in
`dist/basic-sdk-b871f61/` is unchanged and does not include this extension.

Enable it on an existing authenticated service:

```python
service = LocalA2AService(
    engine=engine,
    inbox=inbox,
    spec=spec,
    authenticate=authenticate,
    url="http://127.0.0.1:8000/rpc",
    enable_run_events=True,
)
```

The same option is available on a borrowed `A2AApplication`, including with a native
async authority. Keep the existing host-owned Worker, engine and Inbox lifecycle.
An enabled application requires `events` in the original controls' sync/async mode
when this route is called. Existing applications and structural A2A clients do not
gain new required ports when the extension is disabled, which is the default.

## Read and resume

```python
from relf_agent import A2AClient

client = A2AClient(url, headers=host_authorization_headers)
try:
    page = await client.get_events(task_id, cursor=saved_token, limit=100)
    for record in page["events"]:
        consume(record["event"])
        save_cursor(record["cursor_token"])
finally:
    await client.aclose()
```

Use `cursor=None` initially. Save a cursor only after consuming its event. Reusing
an older cursor redelivers the same committed events; this is not exactly-once
delivery or an atomic consumer acknowledgment. Once all returned events have been
consumed, `page["cursor_token"]` is their last cursor. An empty page retains the
request cursor. It does not mean the Run has finished; inspect the original Task
and poll with host-chosen backoff when needed.

The Agent Card advertises `urn:ralf:a2a:run-events:v1`. JSON-RPC method `tasks/events`
accepts exactly `id`, optional `afterCursor` and optional `limit` (1–1000, default
100). The result contains `kind="ralf.event-page"`, `taskId`, `events` and
`cursor_token`. Each record is the original `EventEnvelope` wire shape. The client
checks Task identity, consecutive sequences, exact record cursors and the final
cursor before returning a page. This is a RALF extension, not standard A2A history,
SSE or model-token streaming; the Card's standard streaming capability stays false.

## Bounds, identity and interruption

Every request authenticates through the existing host callback, matches the
engine's trusted Scope, checks the cursor's Scope/Run and reads the original Run's
status. A cursor is encoded identity and position, not authentication or permission.
Do not expose business events without trusted access control. The extension does
not add enterprise identity, resource ACL or event redaction.

The original reader validates each page and bounds it to 1000 records/4,000,000 bytes.
HTTP responses obey the configured `max_response_bytes` (default 256 KiB), including
the JSON-RPC wrapper. A byte-limited page returns the fitting prefix and its last
returned cursor; subsequent events are read again on the next request. No producer
queue grows while clients are disconnected. If a single event cannot fit, or the
source page exceeds its bound, the request fails without publishing a new cursor;
reduce `limit` for an oversized source page, or inspect a large single event through
the existing SDK with appropriate trusted handling. Events are never silently cut.

Closing the HTTP client does not cancel the business Run. Each page is a bounded
read request, not a hosted long-running subscription. The existing HTTP request
timeout bounds observation, not the business deadline. If an ASGI request Task is
cancelled, the private event reader is cancelled and joined. Socket disconnect
does not prove an already dispatched backend query has stopped immediately; the
host still owns its request/backend lifecycle. Keep the same authority/storage
and identity to resume from a saved cursor after restart.

The later [Run control extension](http-run-controls.md) adds opt-in approval,
manual reconciliation and host recovery wakeup with Local evidence. It is supplied
in a separate candidate; the event-only wheel above remains immutable. P3-3 still
requires cumulative command-capacity behavior and complete selected Local/Temporal
service acceptance. S2 Coding Session and its original 360-second gate stay open;
these extensions do not change their support or execution protocols.

The subsequent [HTTP/Temporal/PG acceptance](../architecture/reviews/2026-10-16-http-temporal-acceptance.md) exercises this same cursor route against the original native async Temporal authority, with actual HTTP host process restart. Its artifact, exact scenarios, PostgreSQL effects and retained failures are recorded separately. This does not turn polling into SSE or certify the full third-stage matrix.

## Use standard A2A Task streaming

Set `enable_task_streaming=True` on `LocalA2AService` or
`A2AApplication`. The A2A 0.3.0 Agent Card then advertises
`capabilities.streaming: true`. The same JSON-RPC POST endpoint accepts
`message/stream` with the original message parameters and
`tasks/resubscribe` with the original Task ID.
[A2A JSON-RPC streaming](https://a2a-protocol.org/v0.3.0/specification/#72-messagestream)

```python
from contextlib import aclosing
from relf_agent import A2AClient

async with aclosing(A2AClient(rpc_url, headers=host_authorization_headers)) as client:
    async with aclosing(client.stream_message("order-42", {"order": 42})) as stream:
        task = await anext(stream)
        async for update in stream:
            render(update)

    async with aclosing(client.resubscribe_task(task["id"])) as stream:
        async for snapshot_or_update in stream:
            render(snapshot_or_update)
```

Each connection starts with the current Task, followed by observed status changes
and an artifact update when a result appears. A Task that is already paused or
finished can arrive as a single snapshot. An update that reaches an approval,
input, reconciliation or terminal state ends this streaming cycle. Apply the
original control and resubscribe to observe the next cycle.

Disconnecting closes the observation. The same message parameters and
`messageId` retrieve the original Task through either submission method.
Resubscription starts at the current Task state and shares the request timeout
and response byte budget configured on the application. The SDK signals incomplete
observations that end before a final status. For exact replay of committed
Run events, use the original event cursor on `subscribe_events()`.

The official Python `a2a-sdk` works with this endpoint in 0.3 mode. Both
`0.3.26` and `1.4.0` were verified with Agent Card discovery, submission,
resubscription, and duplicate message recovery. Streaming requests accept the
optional boolean `configuration.blocking` and observe through SSE. The polling
`message/send` method still requires polling configuration. Authorized
streaming requests receive JSON-RPC errors as SSE data frames, including
unknown Tasks and conflicting message identities.
[Client verification](../architecture/reviews/2026-12-03-a2a-official-interoperability.md)

## Use native A2A 1.0 JSON-RPC

Set `enable_v1_jsonrpc=True` on `LocalA2AService` or `A2AApplication`.
Send `A2A-Version: 1.0` for Agent Card discovery and RPC calls. The 1.0
Agent Card advertises both versions on the existing RPC URL. A missing header
selects 0.3, including for RELF `A2AClient` callers using its default protocol. The official
Python `a2a-sdk` 1.4.0 client sends the header and selects the native transport.

The 1.0 interface provides `SendMessage`, `GetTask`, and `CancelTask`. Set
`enable_task_streaming=True` to add `SendStreamingMessage` and
`SubscribeToTask`. `SendMessage` waits for a result or an interrupted Task
state by default. Set `configuration.returnImmediately` to `true` to poll
or subscribe separately. This delivery choice does not change the submission
identity. Native streams carry a Task snapshot first, then status and artifact
updates. Use `GetTask` for a Task that is already terminal.

The host authenticates both versions and scopes them to the same Inbox and Run.
Timeouts and disconnects affect the observation. The Run remains available using
the original Task or message ID. The RELF approval, reconciliation, receipt, and
event cursor extensions are accessible through their original 0.3 routes.
Push notifications, extended cards and gRPC remain outside this preview.
[Protocol specification](https://github.com/a2aproject/A2A/blob/main/docs/specification.md#9-json-rpc-protocol-binding) · [Acceptance](../architecture/reviews/2026-12-03-a2a-native-jsonrpc.md)

### 通过 HTTP+JSON 提供 A2A 1.0

安装后可用 `relf init my-agent --template a2a` 生成离线示例。在应用目录设置
`RALF_A2A_TOKEN`，然后运行 `python -m agent_app serve --rest --task-streaming`。
自定义宿主可给 `LocalA2AService` 或 `A2AApplication` 传入与 JSON-RPC
同源的 `rest_url`。例如把 REST 基址设为 `http://127.0.0.1:8000/a2a`，
JSON-RPC 仍使用 `/rpc`。显式启用 `enable_task_listing` 和
`enable_task_streaming` 后提供分页与 SSE。

客户端在发现和请求时发送 `A2A-Version: 1.0`，由 Agent Card 选择
`HTTP+JSON` 接口。官方 Python SDK 可通过
`ClientConfig(supported_protocol_bindings=["HTTP+JSON"])` 固定传输。

| 操作 | 相对 REST 基址的路径 |
| --- | --- |
| 提交消息 | `POST /message:send` |
| 提交并观察 | `POST /message:stream` |
| 读取任务 | `GET /tasks/{id}` |
| 分页查询 | `GET /tasks` |
| 取消任务 | `POST /tasks/{id}:cancel` |
| 续订任务 | `POST /tasks/{id}:subscribe` |

REST 与 JSON-RPC 共用原 Scope、消息身份、Inbox 和 Task。流中发送原生
StreamResponse。Task 等待输入或到达终态时关闭流，后续可通过原 Task
读取、回复或续订。
RELF 专有审批、核验及消息回执扩展通过 JSON-RPC 调用。内置客户端也可
[显式选择 HTTP+JSON](#使用内置-httpjson-客户端)。
[A2A 1.0 HTTP+JSON 规范](https://a2a-protocol.org/v1.0.0/specification/#11-httpjsonrest-protocol-binding)

### Use the built-in 1.0 client

Construct `A2AClient` with `protocol_version="1.0"` to select JSON-RPC 1.0.
Discovery verifies that the configured URL is advertised for that version.
An ambiguous or rejected submission leaves its original message ID available
for retry on the selected protocol. Standard operations keep that protocol
through discovery, polling and SSE. A native Task uses the SDK's usual
`kind`, `status.state` and Part fields. A peer may also return a direct
Message for a simple request.

```python
from contextlib import aclosing
from relf_agent import A2AClient

async with aclosing(A2AClient(rpc_url, headers=auth, protocol_version="1.0")) as client:
    await client.discover()
    task = await client.send_message(
        "diagnosis-1", {"service": "billing"}, return_immediately=False,
    )
    if task["kind"] == "task" and task["status"]["state"] == "input-required":
        task = await client.send_message(
            "diagnosis-region-1", "eu-central", task_id=task["id"],
            return_immediately=False, history_length=4,
        )
    if task["kind"] == "task":
        recent = await client.get_task(task["id"], history_length=4)
        page = await client.list_tasks(context_id=task["contextId"], page_size=20)
```

Initial and Context submissions keep the SDK input envelope
`data: {"input": ...}`. A `task_id` selects a native clarification reply using
a string or JSON object. A `context_id` alone starts the next Task in the
same Context. The blocking example waits for a result or an interrupted
Task. Omit `return_immediately=False` to poll. `stream_message` and
`resubscribe_task` use native SSE, and `list_tasks` returns the peer's
`nextPageToken` for the next page. Keep the same filters when reusing a token.

RELF-specific receipt and Run control calls explicitly use their extension
routes on peers that support 0.3. For managed delegation over 1.0, both
ends can opt into the native receipt extension below. Use the selected
protocol for retries.
[A2A versioning specification](https://a2a-protocol.org/latest/specification/#36-versioning) · [Acceptance](../architecture/reviews/2026-12-03-a2a-native-client.md)

### 使用内置 HTTP+JSON 客户端

为 `A2AClient` 指定 `protocol_version="1.0", transport="rest"`，并传入
Agent Card 中 `HTTP+JSON` 接口的基址。提交、查询、列表和取消沿用上面的
消息及 Task 结构，`stream_message` 提交并观察，`resubscribe_task` 续订已有
Task。例如重连已经提交的任务：

```python
from contextlib import aclosing
from relf_agent import A2AClient

async with aclosing(
    A2AClient(rest_url, headers=auth, protocol_version="1.0", transport="rest")
) as client:
    await client.discover()
    async with aclosing(client.resubscribe_task(task_id)) as updates:
        async for update in updates:
            print(update)
```

流断开后可用同一个 Task ID 查询、续订或显式取消。只关闭观察流会保留原
Task。客户端会验证卡片中的绑定和地址。使用 RELF 消息回执、已审批的受管
委派或 Run 控制扩展时，请选择提供相应扩展的 JSON-RPC 接口。
[A2A 1.0 HTTP+JSON 规范](https://a2a-protocol.org/v1.0.0/specification/#11-httpjsonrest-protocol-binding)

### Delegate with native A2A submission receipts

A RELF host can enable `enable_native_receipts=True` alongside
`enable_v1_jsonrpc=True`. The 1.0 Agent Card then advertises
`urn:relf:a2a:message-receipts:v2`. The authenticated
`relf/GetTaskByMessage` operation uses the original Inbox submission receipt
and original scoped Task. SQLite and PostgreSQL Inbox support this route.
A custom Inbox supplies the same-mode `envelope(scope, message_id)` lookup
for its committed immutable envelope.

```python
from contextlib import aclosing
from relf_agent import A2AClient, A2AToolSource, ToolPolicy, ToolRegistry, register_tool_source

async with aclosing(A2AClient(
    rpc_url, headers=auth, protocol_version="1.0", native_receipts=True,
)) as client:
    source = A2AToolSource(client)
    tools = ToolRegistry()
    await register_tool_source(
        tools, source, policies={
            "remote_agent": ToolPolicy(
                "1", effect="queryable_write", requires_approval=True,
                effect_key_argument="message_id", reconciler=source.reconcile,
            ),
        },
    )
    # Assemble and run the parent Agent with tools inside this client lifetime.
```

Registration verifies the extension on the configured peer. The original
managed effect key becomes the submission's Message ID. After response loss,
`get_by_message` and the tool reconciler use the read-only 1.0 receipt method
with the same ID. A reply or control receipt cannot be used as a submission
receipt. The parent adopts a result after the peer confirms completion.

The managed executor also checks the registered source identity before and
after receipt lookup. If it changes, the original Action remains pending
reconciliation. After restoring the source, resume the same parent Run.

If the Inbox has accepted the envelope and the original Run or Session Turn
was admitted before the Inbox completion was lost, the 1.0 receipt lookup can
read the original admission. It matches the scoped command and the exact
submission, including the selected definition and budget. The observer uses
the Local command receipt, Temporal Workflow, or public Registry and Session
Coordinator. Upgraded scoped Session Workers provide the receipt query.
The lookup leaves the original Inbox and execution state as observed.

An Inbox envelope by itself supplies no original Task. While evidence is
missing or the recovered Task is still working, the parent effect stays
unresolved. When inline image input and native receipts are both enabled,
LocalEngine with SQLite and TemporalEngine record the wire digest and an
admission fingerprint in the Inbox. The fingerprint can locate the original
stateless Task even if the Inbox completion was lost. Prompts and image
bytes stay with the original Run. Scoped Temporal requires an updated Worker
for the fingerprint query. Older image envelopes can still resolve by their
completed Inbox receipt, or be retried with the same Message ID and original
image input. The existing 0.3 tools continue using their original receipt path.
[Image acceptance](../architecture/reviews/2026-12-03-a2a-image-receipt-recovery.md)

[A2A extension declaration](https://a2a-protocol.org/latest/specification/#461-extension-declaration) · [Acceptance](../architecture/reviews/2026-12-03-a2a-native-receipts.md)

### Configure A2A delegation in a Profile

Use this tool component in a Local or Temporal Profile, or in a tool bundle.
The peer must advertise the native A2A 1.0 receipt extension. The async
builder discovers the peer during assembly and owns its HTTP client.

```toml
[profiles.components.tools]
adapter = "a2a"

[[profiles.components.tools.config.peers]]
name = "inventory"
url = "https://inventory.example.com/rpc"
version = "1"
bearer_token_env = "RELF_INVENTORY_TOKEN"
```

Set the bearer token in the process environment before assembly. Only the
environment variable name goes in the declaration. Use HTTPS for remote
peers. HTTP is supported for loopback development.

Add `inventory` to an Agent's tools or select it with
`GraphNode("lookup", tool="inventory")` in a Local graph. The tool accepts
`{"input": ...}`. The builder registers it as a queryable write and supplies
the original effect key as the remote Message ID. Approval defaults to
`true`. A trusted Profile can explicitly set `requires_approval = false`.
Temporal requires its existing durable `effect_journal` component for this
effect category.

The source identity binds the endpoint, protocol, local Scope and credential
reference. Rotate the token within that reference for the same remote
principal. If the logical peer or remote principal changes, use a new
tool/Profile version. Assembly checks every declaration before discovery and
closes its owned clients if any discovery fails.
[Acceptance](../architecture/reviews/2026-12-03-a2a-profile-delegation.md)

### Continue a managed A2A conversation

Set `contextual = true` on the peer entry to delegate multiple turns to
one remote conversation. SDK callers can use `A2AContextToolSource`. The
peer needs a scoped Session backend and must enable `enable_v1_jsonrpc`,
`enable_task_contexts`, and `enable_native_receipts`. Discovery checks both
native receipt and managed Context support before registering the tool.

Start with `{"input": {"order": "ZX-41"}}`. The completed result includes
`task_id`, `context_id`, `state`, and `result`. For the next turn, submit
`{"input": {"recall": true}, "context_id": first["context_id"]}` to the
same tool and peer. Each turn creates a distinct Task and goes through its
own approval or explicit Profile policy. The approved arguments include the
requested Context.

When a reply is lost, recovery reads by the original Message ID. The
reconciler checks that the completed Task belongs to the requested Context.
The peer's Session authority rejects overlapping turns and maintains the
conversation history. An approval or other interruption on the peer can be
handled through the peer's original controls. Existing stateless tool
declarations keep their original input and result shapes.
[Acceptance](../architecture/reviews/2026-12-03-managed-a2a-context.md)

### List native A2A Tasks

Set `enable_task_listing=True` alongside `enable_v1_jsonrpc=True` on a host
using Local with SQLite or a Temporal Engine with updated Workers. The endpoint
lists root Runs within the authenticated Scope, including roots submitted through
other entry points to the same authority. Use a separate Scope when a host needs
a separate catalog.

`ListTasks` takes `pageSize` from 1 to 100 and defaults to 50. It supports
`contextId`, `status`, and an inclusive RFC 3339 `statusTimestampAfter`.
Pass the returned `nextPageToken` with the same filters to continue. An empty
token ends the traversal. Results are ordered by the latest committed status
revision timestamp and Run ID. Each page is a live read. A task updated after
the prior page can move ahead of its cursor and appear on a fresh first page.
Artifacts are omitted by default. Set `includeArtifacts` to request them.
Per-page byte limits can reduce the number of tasks returned.

```python
from a2a import types

request = types.ListTasksRequest(page_size=20)
page = await client.list_tasks(request)
if page.next_page_token:
    request.page_token = page.next_page_token
    next_page = await client.list_tasks(request)
```

Custom authorities can implement the optional `page_root_runs(query)` reader
using `RootRunQuery` and `RootRunPage` from `relf_agent.run_listing`. It follows
the authority's existing sync or async mode, with validated Scope, ordering,
filters and lookahead.

Temporal discovers standalone roots from the original scoped or public Registry
and reads their status revision and timestamp from the original Workflows.
It requests details only for the page and its lookahead. Each page reads status
headers across the scoped catalog, in batches of up to 16. The standalone catalog
covers queryable Workflow Histories within the existing Registry capacity.
Session Turns can be listed by their original Context. Managed children stay
outside the catalog. A selected revision that changes during a read triggers
one fresh observation.
[ListTasks specification](https://github.com/a2aproject/A2A/blob/main/docs/specification.md#314-list-tasks) · [Local acceptance](../architecture/reviews/2026-12-03-a2a-task-list.md) · [Temporal acceptance](../architecture/reviews/2026-12-03-temporal-task-list.md)

### Continue a native A2A Context

Set `enable_task_contexts=True` with `enable_v1_jsonrpc=True`. The host uses
its existing Session configuration, such as a Local Engine with colocated
`SQLiteMemory` or a scoped Temporal release with Sessions enabled.
A public Temporal deployment uses a registered release with
`enable_sessions=True`, `deployment_sessions=True`, and its existing
deployment admission policy.
Send a new text or data Message without an identity target to open a Context.
Save the returned Task's `contextId`. Follow-up Messages with that
`contextId` and a fresh `messageId` enter the next Turn of the same Session
and receive a separate Task ID. The first Task is the durable Context address.

```python
from a2a import types

message = types.Message(
    message_id="order-follow-up-1",
    context_id=original_task.context_id,
    role=types.Role.ROLE_USER,
    parts=[types.Part(text="Which order did I mention?")],
)
async for event in client.send_message(types.SendMessageRequest(message=message)):
    render(event)
```

The Session accepts one unsettled Turn at a time. A busy rejection keeps its
original command receipt. Once the previous Turn settles, submit any new
attempt with a fresh message ID. A retry of an accepted message returns its
original Task. The Context route requires the original first Task to remain
queryable. `ListTasks(contextId=...)` filters to that Context's Turns.

Positive `historyLength` on native submission, lookup or listing requests
returns a suffix of the Task's original user Message and its committed
successful result. A zero or absent length omits task history. This option
affects delivery only. The Task's model receives previous accepted Turns from
the Session. For a pending question on the current Task, use the native reply
route below or the explicit `ralfInput` extension. Enabling native replies also
adds the Task's durable questions and answers to its history.
[Multi-turn specification](https://github.com/a2aproject/A2A/blob/main/docs/specification.md#343-multi-turn-conversation-patterns) · [Acceptance](../architecture/reviews/2026-12-03-a2a-context.md)

### Answer a native A2A Task question

On the borrowed `A2AApplication`, set `enable_native_input_replies=True`
alongside `enable_v1_jsonrpc=True` and `enable_user_input=True`. Register the
intrinsic `request_input` tool with the Agent's policy. The SQLite and PostgreSQL
Inbox adapters support this route. Configure the PostgreSQL database with UTF-8.
A custom Inbox implements `envelope(scope, message_id)` in the same sync or
async mode as its existing methods. The method returns the original immutable `MessageEnvelope` from the
authenticated Scope before and after completion, or `None` for an unknown
message. Its visibility and identity follow the same durable commit as `accept`.

When a Task owns one addressable pending question, the standard
`status.message` (or streamed `statusUpdate.status.message`) contains the
prompt. Answer with the Task ID, a fresh message ID and one text or data part.
The Task supplies the Context when the client omits it. A supplied Context
must match. One text part supplies a string and one data part supplies its
object. The original reply schema and permission checks still apply.

```python
from a2a import types

reply = types.Message(
    message_id="region-answer-1",
    task_id=pending_task.id,
    role=types.Role.ROLE_USER,
    parts=[types.Part(text="eu")],
)
async for event in client.send_message(types.SendMessageRequest(message=reply)):
    render(event)
```

Save the message ID for retries. The Inbox binds it to the first accepted
question and the original execution authority processes the reply. Reusing
the same ID and content recovers that command's disposition even after a later
question appears. The returned Task reflects its current state. An explicit
rejection remains recorded. Pick a new message ID for a new answer or corrected
content. If multiple questions are pending or a descendant owns the question,
use the explicit `ralfInput` pending-target controls. Approvals, effect
reconciliation and cancellation still use their original controls. On Local,
configure the host wakeup to drive a queued Run and resume a Run after it accepts
a reply. Temporal continues on its original Workflow in both scoped and public
deployment mode.

[A2A multi-turn interaction](https://github.com/a2aproject/A2A/blob/main/docs/specification.md#63-multi-turn-interaction) · [Acceptance](../architecture/reviews/2026-12-03-a2a-native-input.md)

### Read a native A2A Task's question and reply history

With `enable_native_input_replies=True`, a native text or data Task exposes
its original user Message, the questions owned by that Task, their accepted
replies and an optional committed result. A question uses the same message ID
in history as it did in `status.message`. An accepted reply keeps its original
command ID. Rejected replies are excluded. Pending or canceled questions retain
their prompt. The Local Run or the scoped Temporal Workflow supplies this
history, so a lost Inbox receipt does not hide a reply already accepted by the
Run. Provider transcripts, tool internals and descendant Run messages stay
outside the Task history.

```python
from a2a import types

task = await client.get_task(types.GetTaskRequest(id=task_id, history_length=8))
for message in task.history:
    render(message)
```

`GetTask`, `ListTasks`, and the Task response to `SendMessage` or
`SendStreamingMessage` accept `historyLength`. A positive value caps the
number of most recent messages returned in chronological order. The hosted
response byte limit can shorten this suffix. Zero or an absent length omits
the field. `ListTasks` can return message history while keeping the artifact
field omitted. A streamed status update continues to carry the current prompt.
Reconnect with `GetTask` for the durable history.

[A2A History Length Semantics](https://a2a-protocol.org/latest/specification/#324-history-length-semantics) · [Acceptance](../architecture/reviews/2026-12-03-a2a-task-history.md)

### A2A 1.0 任务 Webhook

启用 `A2APushNotifications` 后，A2A 1.0 Agent Card 会声明
`pushNotifications`。宿主使用现有 Task 认证和执行配置，并按 Scope
注册精确的 HTTPS 回调地址。地址、可选的出站 Bearer 凭据和投递存储均由宿主配置。

```python
from relf_agent import A2AApplication, A2APushNotifications

async with A2APushNotifications(
    "task-notifications.sqlite",
    targets={scope: {"https://receiver.example/hooks/tasks": receiver_bearer}},
) as push:
    app = A2AApplication(
        engine_for_scope=engine_for_scope,
        spec=spec,
        inbox=inbox,
        authenticate=authenticate,
        url="https://agent.example/rpc",
        enable_v1_jsonrpc=True,
        rest_url="https://agent.example/a2a",
        task_push=push,
    )
    # 在宿主任务组中运行 push.run(app, stop_event=stopping)。
    # 宿主设置 stopping，等待任务结束后退出上下文。
```

客户端可通过 `A2AClient.send_message(..., push_notification={"url": callback_url})`
在新任务上登记回调；也可对已接纳 Task 调用
`create_task_push_notification`、`get_task_push_notification`、
`list_task_push_notifications` 和 `delete_task_push_notification`。
对应的 A2A 1.0 JSON-RPC 和 HTTP+JSON 操作共用认证、Task 归属检查和注册记录。
0.3 仍使用原发现与执行能力。 [A2A 1.0 推送规范](https://a2a-protocol.org/v1.0.0/specification/)

投递端从原 Local 或 Temporal Task 读取最新状态，先保存待发送的
`StreamResponse`，收到 HTTP 2xx 后再更新已确认版本。重启或回包丢失时
重试同一 payload 和 `Idempotency-Key`。接收器应使用这个键去重。
单个 Task 的查询或投递暂不可用时独立退避，其他任务可以继续投递。终态确认后停止推送；删除成功后，投递器不会再领取该订阅。更新按观察到的状态快照
合并，逐事件读取仍通过 Run 事件入口。超出响应上限时退化成带 Task ID 和
状态的 `statusUpdate`。

默认推送库使用同主机单所有者文件协调和仅属主可读写的 SQLite 文件，
容量包括已完成记录和删除标记。生产宿主应配置受信回调及出站网络策略。
默认 HTTPS 请求关闭重定向和环境代理，入站客户端可以选择宿主已配置的
Bearer 认证，不能提交新的出站凭据。可选的通知 token 只在回调请求头中使用，
不会出现在配置查询或模型输入。 [A2A 推送安全边界](https://a2a-protocol.org/v1.0.0/specification/#132-push-notification-security)

#### 由本机 A2A 服务管理投递

`LocalA2AService` 可以在 ASGI 启动时接管投递循环。配置时将
`task_push` 与 `manage_task_push=True` 一并传入。

```python
push = A2APushNotifications(
    "task-notifications.sqlite",
    targets={scope: {"https://receiver.example/hooks/tasks": receiver_bearer}},
)
service = LocalA2AService(
    engine=engine,
    inbox=inbox,
    spec=spec,
    authenticate=authenticate,
    url="https://agent.example/rpc",
    enable_v1_jsonrpc=True,
    task_push=push,
    manage_task_push=True,
)
```

直接嵌入服务时，可调用 `await service.start()` 和 `await service.aclose()`。
关闭时先停止领取并等待已开始的投递，再释放投递存储。取消关闭等待时，
后台清理继续。未确认的回调在重启后沿用原消息和去重键。
投递循环意外退出时，`service.errors` 记录 `push_dispatch_failed`，
Task 查询和原执行权威继续可用。宿主可关闭服务并用同一数据库重建投递。
默认由调用方管理投递器。直接使用 `A2AApplication` 时，宿主继续自行启停。

#### 补发耐久状态转换

宿主可以用 `A2APushNotifications(..., delivery_mode="transitions")`
让新登记的回调从原 Run 的保留事件开始补发。注册需要原执行权威支持事件读取。
该模式发送提交、执行、审批请求、批准及输入续接等可由原事件确定的
`statusUpdate`，并在扫描完积压后发送当前 Task 快照（包括终态及结果）。
对已运行的 Task 新登记回调时，这些状态也可以来自注册之前的保留事件。

历史通知的 `metadata.ralf` 提供 `eventSequence` 和 `eventKind`，
不转发参数、审批摘要、模型内容或原事件数据。历史子 Run 状态和无确定投影的
事实可通过原 Run 事件入口读取。遇到无法读出的事件序列缺口时，推送退避，
保持原游标。已确认的投递推进保留游标，失败重试沿用同一投递键和 payload。
已有回调的投递模式由注册时固定。默认的新回调仍发送观察到的 Task 快照。回滚到只支持快照的投递器时，转换模式的登记保留，恢复新版投递器后继续。

#### 补发工作流树中的子 Run 状态

组合工作流可将推送模式设为 `delivery_mode="tree-transitions"`，并在
`A2AApplication` 上指定现有的 `run_tree_authority_locator`。
注册和恢复使用原 Run 树的 Scope、发布身份和父子关系验证。回调始终以最初订阅的
Task 为资源。根 Run 的状态转换使用 `statusUpdate`；子 Run 的已知状态使用根
Task 下的 `artifactUpdate`。子 Run 更新的 `metadata.ralf` 包含
`runPath`、`eventSequence` 和 `eventKind`，产物数据提供子 Run ID 和状态，
同一子 Run 的更新使用同一个产物 ID。 [A2A 1.0 更新类型](https://a2a-protocol.org/v1.0.0/specification/)

每个 Run 保留独立游标。若接收器确认丢失，投递器会重试同一更新和投递键，
确认后才推进这次更新对应的树检查点。根 Task 的终态快照在已发现的子 Run
结束且保留事件读完后发送。不同子 Run 的序列彼此独立。旧投递器会保留这些
订阅和待确认记录，切回支持树的投递器后续送。

#### 用 PostgreSQL 在多个宿主间分担投递

安装 `relf-agent[postgres]`，在 PostgreSQL 创建专用 schema，并让各宿主使用
同一数据库、schema、容量设置、回调授权配置及原 Run 访问配置。使用直接连接
或保留会话亲和性的池化方式。投递器拥有连接，以会话级 advisory lock
协调同一订阅，使用数据库时间计算退避。首次连接会创建订阅表及索引，
数据库角色需要相应 schema 的访问和创建权限。SQLite 文件保持独立。
[PostgreSQL 会话锁](https://www.postgresql.org/docs/current/explicit-locking.html#ADVISORY-LOCKS)

```python
async with await A2APushNotifications.connect_postgres(
    dsn,
    schema="agent_notifications",
    targets={scope: {"https://receiver.example/hooks/tasks": receiver_bearer}},
    delivery_mode="tree-transitions",
) as push:
    app = A2AApplication(
        engine_for_scope=engine_for_scope,
        spec=spec,
        inbox=inbox,
        authenticate=authenticate,
        url="https://agent.example/rpc",
        enable_v1_jsonrpc=True,
        task_push=push,
        run_tree_authority_locator="orders",
    )
    await push.run(app, stop_event=stopping)
```

投递前提交待发消息。收到 2xx 后，持锁会话才提交确认和游标。宿主失联时，
PostgreSQL 结束旧会话并释放锁，其他宿主可接管。若回调已经到达但确认未提交，
接管方会重发原消息和投递键，接收方应按 `Idempotency-Key` 去重。删除会等
正在持锁的会话完成本次投递。登记删除标记后，其他宿主不会再领取该订阅。
连接中断前已经开始的请求仍可能到达接收方。
数据库断连导致某个投递器退出时，宿主可关闭并重建该实例，复用同一 schema。
订阅记录含待发消息和回调 token，访问权限与备份应按业务数据管理。

## Follow a Run with Server-Sent Events

Set `enable_run_event_stream=True` when constructing `LocalA2AService` or a borrowed
`A2AApplication`. The Agent Card advertises `urn:relf:a2a:run-event-stream:v1` with
`params.path`; an RPC URL ending in `/rpc` exposes `GET /rpc/events`. This optional
RELF route publishes the same durable events as the page API. The standard A2A
Task stream has its own opt-in setting.

### Consume from the Python SDK

```python
from contextlib import aclosing
from relf_agent import A2AClient

async with aclosing(A2AClient(rpc_url, headers=host_authorization_headers)) as client:
    async with aclosing(client.stream_updates(
        task_id, scope=authenticated_scope, after=saved_token or 0,
    )) as updates:
        async for update in updates:
            render(update.kind, update.data, update.authoritative)
            save_cursor(update.cursor.token)
    task = await client.get_task(task_id)
```

Use the Scope selected by your host's authentication. `subscribe_events()` reads
the same connection as original `EventEnvelope` records. `stream_updates()` uses
the same `AgentStreamEvent` type as the Local and Temporal SDK. Both accept an
`EventCursor`, its encoded token, or a nonnegative sequence as `after`.

Each subscription uses one HTTP connection. After it ends or a read fails, start a
new subscription from the last processed cursor. The SDK checks Scope, Run,
sequence, and SSE ID before delivering a record. A timeout, malformed frame, or
truncated response preserves the last delivered cursor. Close a started
subscription before closing its client. If closing the response fails, retry
`aclose()` on the same subscription. A borrowed HTTP client stays open.

### Read the wire format

```shell
curl --no-buffer --get 'http://127.0.0.1:8000/rpc/events' \
  --header "Authorization: Bearer $RALF_A2A_TOKEN" \
  --data-urlencode "id=$RUN_ID"
```

Each `ralf.run` frame carries the original `EventEnvelope` as JSON and uses its
`cursor_token` as the SSE `id`. Save the ID after processing a frame. Reconnect
to the same Run and send the saved token as the `Last-Event-ID` header. Each connection
authenticates through the host callback; the cursor must match the authenticated
Scope and requested Run. Enable [model and tool increment events](agent-stream-updates.md)
in the Runtime to see their committed `agent_update` records on the wire.

The connection follows the Run through approval waits until the original Run reaches
a terminal state, the service's request timeout expires, or the configured
`max_response_bytes` budget fills. Reconnect from the last processed ID after a
rotation, and use `get_task` to distinguish completion from an idle timeout. A
`ralf.error` frame has no cursor. For `event_too_large`, increase the service response
budget within the supported limit or inspect the original event through an authorized
SDK before advancing your cursor.

Disconnecting cancels the private observer and joins its read task. Approvals,
business cancellation and recovery remain separate commands. Event payloads use the
same host access rules as JSON pages. If the host enables `ServiceAudit`, it records
redacted `tasks/streamEvents` outcomes without tokens or payloads.

## Follow a managed Run tree

Set a stable, non-secret `run_tree_authority_locator` on `LocalA2AService` or
`A2AApplication`. Choose a different locator for each independent authority and
keep it across API and Worker restarts. The selected engine supplies original
`events`, `status`, and `diagnostics` in its registered sync or async control mode.
The route is disabled when the locator is omitted.

```python
from contextlib import aclosing

from relf_agent import A2AClient, RunTreeCursor

saved = load_checkpoint()
after = RunTreeCursor.from_dict(saved) if saved is not None else None
async with aclosing(A2AClient(rpc_url, headers=host_authorization_headers)) as client:
    async with aclosing(client.stream_tree_updates(
        task_id, scope=authenticated_scope, after=after,
    )) as updates:
        async for row in updates:
            render(row.path, row.event.workflow_node, row.event.kind, row.event.data)
            save_checkpoint(row.cursor.to_dict())
```

Each row carries the root-to-source Run path and its original
`AgentStreamEvent`. Local graph events recorded in the parent identify their
node through `row.event.workflow_node`. Enable the Runtime's
[model and tool updates](agent-stream-updates.md) to receive incremental events.
The SDK follows committed JSON-RPC pages and polls when the tree is idle.
Use `follow=False` to drain currently available events or
`get_tree_events(task_id, scope=..., after=..., limit=32)` for explicit paging.
The page exposes `events`, `cursor`, and `terminal`. The service reports terminal
after all discovered Runs reach a terminal state and a final read finds no more
events. An empty page with `terminal=False` can occur during execution or an
approval wait. Set an overall observation deadline with `asyncio.timeout` when
needed. Cancelling observation leaves the original Run and approvals active.

The Agent Card advertises `urn:ralf:a2a:run-tree-events:v1`. The JSON-RPC method
`tasks/treeEvents` accepts `id`, an optional `after` checkpoint object, and
`limit` from 1 to 128. The response contains `kind="ralf.run-tree-event-page"`,
`taskId`, `cursor`, `terminal`, and the original `EventEnvelope` records under
`events`. Each page checks the original root Release, trusted Scope and saved
parent-link positions. The client checks each source and consecutive sequence,
then reconstructs the row checkpoints and verifies the final cursor. Save the
last **processed** row's checkpoint. Redelivery from an older checkpoint can be
deduplicated using the source Run ID and its event sequence.

The service caps a tree at 128 Runs including the root and eight descendant
levels. Existing HTTP request and response byte limits apply. The response
returns the fitting prefix or fails if the first remaining event cannot fit.
The route follows children registered by the selected authority. Cross-service
delegations can be observed through their own service. Use existing host access
control for event payloads and model deltas. Optional `ServiceAudit` records
redacted `tasks/treeEvents` outcomes.


### Pause tree observation at a control

Add `stop_on_control=True` when the host also exposes
[Run interaction](http-run-controls.md#discover-human-controls-across-a-run-tree).
The subscription drains currently committed events before ending at an observed
control. Its `control` carries the original `A2AInteractionWait` and
`cursor` marks the last delivered position. Use `control.interaction["controls"]`
to show the original input, approval, or tool reconciliation targets.

```python
async with aclosing(client.stream_tree_updates(
    task_id, scope=authenticated_scope, after=after, stop_on_control=True,
)) as updates:
    async for row in updates:
        render(row.path, row.event.kind, row.event.data)
        save_checkpoint(row.cursor.to_dict())
if updates.control is not None:
    show_controls(updates.control.interaction["controls"])
```

`terminal` marks a drained terminal tree. Each control remains subject to the
original authority's current state when you submit its explicit command.
Reuse the cursor with a new subscription after handling it.
