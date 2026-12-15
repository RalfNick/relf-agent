# MCP HTTP 工具接入

`MCPHTTPTransport` 提供固定目标的 HTTP JSON／POST SSE 工具传输，可替换现有
stdio Transport；Agent／Workflow仍使用相同MCPToolSource、授权、审批和效果协议。
默认每次发现或调用独立握手。调用前在当前远端 Session 重新校验固定工具描述。

## SDK

```python
from relf_agent import (
    MCPHTTPTransport,
    MCPToolSource,
    ToolPolicy,
    ToolRegistry,
    register_tool_source,
)

transport = MCPHTTPTransport("https://your-mcp.example/mcp", version="business-v1")
source = MCPToolSource(transport)
tools = ToolRegistry()
try:
    names = await register_tool_source(
        tools,
        source,
        policies={
            "lookup": ToolPolicy("1", effect="read_only", requires_approval=False),
        },
        prefix="business_",
    )
    # 将 names 放入 AgentSpec.tools 或 GraphNode(tool=names[0])。
    # 先结束／排空使用 tools 的运行，再关闭应用拥有的传输。
finally:
    await transport.aclose()
```

直接注册借用Source／Transport，应用负责关闭；工厂拥有其创建的Transport。
默认握手支持 2025-11-25、2025-06-18、2025-03-26。发现最多32页、256工具，分页游标
不跨Session；远端工具描述变化在tools/call前拒绝。远端annotations不能授予权限。
发现时input／output Schema中`$ref`／`$dynamicRef`仅允许`#`本地片段；不会下载外部Schema。
此准入递归检查整个Schema树，包括示例数据；需要外部Schema资源的服务应预先内联或使用显式离线注册的自定义传输。

## 连接 MCP 2026-07-28 服务

SDK 和 Profile 都可通过 `protocol_version="2026-07-28"` 选择新版 Streamable HTTP。
它在每次 POST 中携带协议版本、客户端信息和能力声明，支持 JSON 响应及本次请求的
SSE 增量。省略此项会使用原握手式协议。`version` 仍用于标记宿主接入定义。

```python
wire = MCPHTTPTransport(
    "https://inventory.example/mcp",
    version="inventory-v1",
    protocol_version="2026-07-28",
    report_progress=True,
)
```

用 Profile 接入时，在相应的 `servers` 条目中加入
`"protocol_version": "2026-07-28"`，沿用现有的 `policies` 和 Scope 配置。
新版是无会话传输，与 `persistent_session`、`resume_streams` 互斥。
SDK 使用指定版本处理目录分页、工具调用、资源读取和提示模板调用。

调用前会重新发现并核对固定工具 Schema。Schema 内合法的 `x-mcp-header`
将对应参数镜像到 `Mcp-Param-*`。空值省略，Unicode 等特殊值按规范编码。
无效注解的工具会从发现结果中排除。新协议身份随工具绑定固定。
默认拒绝服务端返回的待补输入结果。拒绝版本或连接中断时，已提交的调用
沿用原 Action 的效果键和恢复契约。
[MCP 逐请求元数据及 HTTP 绑定](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http)

## 接管服务端表单补输入

对受信 MCP 服务，可用 `MCPFormElicitation` 在宿主界面中接管工具调用、
资源读取和提示模板请求的表单。以下示例把已知服务的区域选项交给应用交互层，
由用户选择 `accept`、`decline` 或 `cancel`。

```python
from relf_agent import MCPFormElicitation, MCPToolSource

async def respond(form, invocation):
    return await app.review_mcp_form(
        server="inventory",
        message=form["message"],
        schema=form["schema"],
        invocation=invocation,
    )

forms = MCPFormElicitation(
    respond, version="inventory-forms-v1", allowed_fields=["region"], max_rounds=2
)
source = MCPToolSource(wire, elicitation=forms)
```

`wire` 使用 2026-07-28 的 HTTP 或 stdio Transport。也可给
`MCPContentSource(wire, elicitation=forms)` 设置同一策略。直接读取内容时
`invocation` 为 `None`，受管理工具会传入原 `InvocationContext`。
Profile 用户可通过自定义异步组件工厂装配宿主回调。

应用应标明服务来源，把消息和 Schema 当作外部数据展示，并由用户明确回复。
接受时返回 `{"action": "accept", "content": {"region": "west"}}`，拒绝或
取消只返回相应 `action`。请只允许非敏感字段。字段白名单、回调版本和轮数随
工具绑定固定。仅接收平面 Schema，支持文本、数字、布尔和枚举，包括多选枚举。
值和 Schema 在继续请求前校验，宿主回调应响应 asyncio 取消。

每轮沿用原业务参数和不透明续传状态，重新核对工具描述。经注册的表单工具
必须是只读，或使用稳定效果键并强制审批的幂等写。业务审批仍适用于原 Action，
表单回复用于向已批准的远端调用补充信息，请据此配置写工具的字段白名单。
传输关闭或取消后会停止续传，并等待已启动的回调退出。表单占用原传输期限，
未完成的写仍按原效果恢复契约处理。当前支持在途交互，持久化挂起和跨宿主接续
表单，以及 URL 输入、远程采样和无输入请求的续传尚未交付。
[MCP 表单规范](https://modelcontextprotocol.io/specification/2026-07-28/client/elicitation)

## 由宿主保存表单并续传

2026-07-28 的无状态 HTTP 提供单轮接口。每次调用都会返回完整 MCP 结果，或返回
`MCPFormCheckpoint` 并释放本轮 HTTP 资源。应用可以把检查点保存到受信存储，并在另一个客户端进程取回。
服务端需要发出可续传的 `requestState`。跨服务端实例续传还依赖服务端共享状态或验签密钥及有效期。

```python
from relf_agent import MCPFormCheckpoint, MCPFormPolicy

forms = MCPFormPolicy(version="inventory-v1", allowed_fields=["region"], max_rounds=2)
fixed = {"forms": forms, "context": invocation, "expected_tool": descriptor.to_dict()}
params = {"name": descriptor.name, "arguments": {"order_id": "A-17"}}

result = await wire.begin_form_request("tools/call", params, **fixed)
if isinstance(result, MCPFormCheckpoint):
    await trusted_store.save(result.to_dict())
    await app.show_forms(result.forms)

# 收到用户回复后，可在另一进程重新装配相同的传输和调用定义。
checkpoint = MCPFormCheckpoint.from_dict(await trusted_store.load(), forms=forms)
result = await wire.continue_form_request(
    "tools/call", params, **fixed, checkpoint=checkpoint,
    answers={"region": {"action": "accept", "content": {"region": "west"}}},
)
```

资源读取和提示模板调用使用相同接口，可省略 `expected_tool`。每次继续前会核对原
Scope、Run、Action、效果键、调用参数、传输及表单策略。工具调用还会重新发现并核对固定
工具声明。用 `checkpoint.forms` 渲染表单，将 `checkpoint.to_dict()` 保存在私有存储。
多轮交互应逐轮保存新的检查点，回复键使用对应表单的 `key`。

宿主负责给每轮提交做原子准入，并记录已派发状态。调用在收到回执前断开时，原结果仍未知，
应由宿主根据远端效果证据处理。需要把表单纳入 Local Run 时，请使用下文的受管理模式。
[MCP 多轮往返和服务端续传状态](https://py.sdk.modelcontextprotocol.io/handlers/multi-round-trip/)

## 在 Local Run 等待 MCP 表单

用 `MCPToolSource(wire, durable_forms=forms)` 将现代 HTTP 工具接入 Local Agent 或
Workflow。通过 `register_tool_source` 选择工具和效果策略。已注册工具可以是只读工具，
或强制审批并固定效果键的幂等写，与在途回调模式的效果要求一致。

```python
source = MCPToolSource(wire, durable_forms=forms)
await register_tool_source(
    registry,
    source,
    policies={
        "apply": ToolPolicy(
            "1", effect="idempotent_write", effect_key_argument="effect_key"
        )
    },
)
```

Run 返回 `waiting_input` 时，从 `status.pending` 选择 `source.kind == "mcp-form"`
的请求。用原 `pending_id` 和 `target_digest` 调用 `engine.send_input()`。回复以表单键
为索引，例如 `{"region": {"action": "accept", "content": {"region": "west"}}}`。
重开相同 Scope 和 SQLite 执行库后可以提交回复。同一命令 ID 返回原回执。
继续驱动原 Run 会沿用 Action、审批、效果键和预算预留。

写入等待回复或等候续传时，同 Scope、同工具和同参数的其他 Run 会等待先前效果确认。
续传派发后响应丢失时，原 Action 进入效果核验。SQLite 提供上述写保护。
自定义执行存储要支持这种写入，需实现 `unresolved_effect` 的待答行为并声明
`mcp_form_waits_version=1`。该模式使用默认 Python ToolExecutor。
Temporal 的注册和服务要求见下节。

## 在 Temporal Run 等待 MCP 表单

Temporal 使用同一 `durable_forms` 注册，并要求 PostgreSQL EffectJournal、默认
Python ToolExecutor，以及以原 Temporal 客户端启动的 Worker。此模式支持使用默认
Tool Activity 的运行路径。当前与部署准入、独立 Tool 执行所有者、工具增量流的组合在装配时拒绝。

原 Workflow History 登记表单、用户提交回执和每轮派发许可。Worker 更换后，用同一
Run、`pending_id` 与 `target_digest` 调用 `await engine.send_input(...)`。
每轮在 History 中有自己的 Activity ID。原 ToolAction、尝试、审批、效果键和预留继续复用。
业务最终回执仍进入原 EffectJournal。续传已派发但响应丢失时，等待效果核验。

待答期间，同 Scope 的同工具同参数写入仍由 PostgreSQL 日志拦截。取消写入等待会
结束表单并保留原核验义务。新 Run 的 History 分别记录派发许可、可知的处理结束状态
和业务效果。首轮确定未获准派发时释放原额度。续传响应丢失时，原 Activity 返回的结束
证据与业务核验分别处理，实际超时仍需要核对执行状态。旧 History 沿用原回放规则。
表单续传令牌保存在 Activity 的 History 中，公共待答表单和 Action 结果只包含其对应的
交互和结果证据。请沿用既有 Temporal History 的访问控制和保留策略。

## 订阅工具与资源目录变更

新版 HTTP 和 stdio Transport 都提供 `subscribe_changes()`。可明确选择工具、
提示模板、资源目录及具体资源 URI。进入上下文后，`changes.accepted` 返回服务端确认
的筛选条件，服务端可以只确认其中一部分。

```python
async with transport.subscribe_changes(
    tools=True,
    prompts=True,
    resources=True,
    resource_uris=["memo://orders/current"],
) as changes:
    async for event in changes:
        if event["kind"] == "tools_list_changed":
            latest_tools = await MCPToolSource(transport).list_tools()
            # 应用审核目录变化后，可为后续任务构建新的工具版本。
```

通知只携带变更类别。具体资源更新同时携带已订阅的 `uri`。订阅有有界缓冲，
应用读取变慢时会对传输施加背压。在途任务继续使用原先固定的工具描述、审批和回执。
重新连接后应重新获取所需目录，再根据事件更新应用视图。

HTTP 使用独立的 POST SSE，关闭订阅上下文会断开该流。stdio 为订阅启动独立子进程，
关闭时尝试通知原订阅 ID，随后等待实际进程退出。`transport.aclose()` 会一并关闭
其订阅。服务端确认须在 Transport 的 `timeout` 内到达。确认后，订阅持续到双方
关闭或连接中断。
[MCP 订阅规范](https://modelcontextprotocol.io/specification/2026-07-28/basic/patterns/subscriptions)

## 读取 MCP 资源与提示模板

`MCPContentSource` 可与 HTTP 或 stdio Transport 配合使用。宿主可以调用
`list_resources()`、`list_resource_templates()` 和 `list_prompts()` 选择条目，
之后调用 `read_resource(uri)` 或 `get_prompt(name, arguments)`。Transport
在原 Session 内消费目录的全部分页，复用时间和消息上限。服务端只需声明
当前操作所需的 MCP 能力。资源正文和提示消息按 MCP 数据返回，由宿主决定如何展示或使用。
[MCP 资源](https://modelcontextprotocol.io/specification/2025-11-25/server/resources) · [MCP 提示](https://modelcontextprotocol.io/specification/2025-11-25/server/prompts)

```python
from relf_agent import MCPContentSource, MCPHTTPTransport


async def read_handbook():
    wire = MCPHTTPTransport("https://mcp.example.com/mcp", version="handbook-v1")
    try:
        source = MCPContentSource(wire)
        catalog = await source.list_resources()
        return catalog, await source.read_resource("mcp://handbook/returns")
    finally:
        await wire.aclose()
```

要在 Agent 或 Workflow 中使用，给同一 Source 传入 `entries`，通过
`register_tool_source()` 选择名称和只读策略。资源读取使用宿主配置的固定 URI，
工具参数为空。提示使用宿主选择的固定模板名称，调用方可填写声明的字符串参数。
收到的内容进入原工具结果和审批流程，宿主可根据应用需求再处理。

HTTP Profile 可在 `servers` 条目中声明相同绑定。以下字段可加入原
`url` 和 `version` 所在对象。

```json
{
  "content": {
    "read_returns": {"uri": "mcp://handbook/returns"},
    "get_review": {"prompt": "review", "arguments": ["topic"], "required": ["topic"]}
  },
  "policies": {
    "read_returns": {"version": "1", "effect": "read_only", "requires_approval": true},
    "get_review": {"version": "1", "effect": "read_only", "requires_approval": false}
  }
}
```

只配置 content 的服务可直接装配。混合服务也可在 `policies` 中继续选择其普通
MCP 工具。目录使用与 `tools/list` 一致的 32 页和 256 项上限。
资源模板由 SDK 提供目录，调用方将选定的具体 URI 交给读取入口。
[验收记录](../architecture/reviews/2026-12-03-mcp-content.md)

## 展示 MCP 原调用进度

在 Local 或 Temporal 启用 `stream_updates/bounded`，并在 MCP HTTP
Profile 的 `servers` 条目添加 `"report_progress": true`。SDK 可向
`MCPHTTPTransport` 或 `MCPStdioTransport` 传入 `report_progress=True`，
同时为 Runtime 配置 `StreamUpdatePolicy`。

启用时，工具调用、资源读取和提示获取会向当前 MCP 请求附带进度标识。
匹配原请求且递增的数值通过 `AgentRun.stream_updates()` 以
`tool_delta` 输出，字段为 `progress` 和可选的 `total`。
展示可能跳过中间值。原 HTTP 流使用 GET 续接时沿用同一标识和计数。
最终结果、恢复和取消继续以原 Run 及工具回执为准。
[MCP 进度规范](https://modelcontextprotocol.io/specification/2025-11-25/basic/utilities/progress) · [验收](../architecture/reviews/2026-12-03-mcp-progress.md)

## 声明装配

Local／Temporal原异步Builder使用`tools/mcp-http`：

```json
{
  "adapter": "mcp-http",
  "config": {"servers": [{
    "url": "https://your-mcp.example/mcp",
    "version": "business-v1",
    "prefix": "business_",
    "policies": {"lookup": {
      "version": "1", "effect": "read_only", "requires_approval": false
    }}
  }]}
}
```

config仅包含1–32个servers；每项必须url/version/policies，另可有prefix/headers/
timeout/max_message_bytes/max_operation_bytes/resume_streams/persistent_session/oauth_client_credentials/content。每个policies明确选择1–256个工具，
使用原ToolPolicy基本字段。同步build在分配前拒绝并提示abuild。构建先纯预检，
再拥有Transport并发现；Schema保留effect key及名称冲突继续按原Registry规则校验。
部分发现失败排空已拥有资源。可查询写的Python reconciler由SDK显式提供。
`report_progress` 是可选的展示设置，需配合原 `stream_updates`。

当工具开启审批时，可在 `policies.<工具名>` 中设置
`"approval_rejection": "model_feedback"`。拒绝后 Agent 收到原调用的未执行反馈，
本次 MCP 工具调用保持关闭。[审批拒绝与后续交接](managed-tools.md#审批拒绝后的模型反馈)


## 在发现和多次调用之间复用会话

服务端需要保留同一 MCP Session 的状态时，可使用
`MCPHTTPTransport(url, version="business-v1", persistent_session=True, session_scope=scope)`。
直接装配时，`session_scope` 默认为 `Scope()`。Local 和 Temporal Profile
在对应 `servers` 项中设置 `"persistent_session": true`，工厂使用宿主传入的
可信 Scope 建立绑定。受管理工具调用必须匹配该 Scope。一份 Transport 对应
一个 Scope，可由同一 Scope 的多个 Agent 调用。

Transport 在首次发现或调用时协商 Session。服务端需返回会话标识。
同一实例串行使用一个 Session，保持递增的 RPC ID，并在每次工具调用前重新
发现和复核固定工具描述。每个操作有独立的时间和字节预算。等待时取消将
阻止该申请发出请求。

传输错误或会话失效会退役当前 Session，本次操作沿原失败路径处理，下一次
独立操作才建立新会话。可以同时启用 SSE GET 续接，在原 Session 内取回
中断的响应。关闭时先停止接收新请求并排空实际调用，再发送会话清理请求。
取消等待关闭后，可以继续调用 `aclose()` 等待同一清理完成。

Session 随 Transport 实例结束。重开 SDK 或替换 Worker 时由新实例重新协商。
业务写回执、审批和未知效果继续由原执行权威恢复。
[MCP 会话管理规范](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports#session-management)

## 续接中断的 POST 响应流

服务端支持带事件 ID 的 Streamable HTTP 时，可在构造
`MCPHTTPTransport` 时传入 `resume_streams=True`，也可在 Profile 对应
`servers` 条目中设置 `"resume_streams": true`。默认关闭。改变此选项
会改变工具源绑定身份，部署时应使用新的运行定义。

已协商 MCP Session 的发现或工具调用遇到 SSE 提前结束或读取连接中断时，
传输可从最近一个已处理且有有效 ID 的事件续接。带 ID 的空数据帧也可作为
起始游标。按规范，传输会等待服务端 `retry` 指定的毫秒数。等待和续接共用
原操作的时间、字节和消息额度。等待期间取消会阻止 GET 派发。

每条原 RPC 最多续接一次，向同一端点发出带 `Last-Event-ID` 的 GET。
请求使用原会话和协议版本，并且仅采纳与原 RPC ID 一致的 SSE 响应。
会话变化、游标缺失、
超限、无效响应和续接失败沿原错误处理。整个过程只有一次 `tools/call`
POST。写操作已提交而回执仍取不到时，原执行权威继续处理未知效果。
[MCP 续接规范](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports#resumability-and-redelivery)

## 服务间 OAuth 鉴权

使用预注册的服务账号时，可在原 `mcp-http` Profile 的 `servers` 项中添加
`oauth_client_credentials`。同一配置适用于 Local 和 Temporal。

```json
{
  "token_url": "https://id.example.com/oauth2/token",
  "client_id": "relf-service",
  "client_secret_env": "RELF_MCP_CLIENT_SECRET",
  "scope": "tools.read"
}
```

SDK 也可将 `MCPClientCredentials(...)` 作为
`MCPHTTPTransport(..., oauth_client_credentials=credentials)` 的参数。
与持久会话一样，直接装配时可用 `session_scope` 绑定可信 Scope，默认为
`Scope()`。Profile 使用宿主提供的 Scope。鉴权不会改变 RELF 的工具授权
和审批规则。

授权端点和 MCP 端点均使用固定 HTTPS 地址。框架通过
`client_secret_basic` 获取 Bearer 令牌，向授权端点提交 MCP URL 作为
`resource`，并将令牌只发给配置的 MCP 端点。凭据在令牌交换时读取，
令牌仅在进程内缓存。缺少 `expires_in` 的令牌只用于当前操作，已过期或
收到 401 的令牌会在后续独立操作中重新获取。原工具 POST 不因鉴权失败自动
重发。可同时启用持久会话和 GET 续接，单次操作的请求共用该次获取的令牌。
[MCP OAuth Client Credentials](https://modelcontextprotocol.io/extensions/auth/oauth-client-credentials)

## 数据与生命周期

固定HTTP(S) URL禁止凭据、query、fragment、空白／控制字符；禁环境代理、重定向、
自动业务重试和压缩。显式头被复制，发布仅保存头名和值摘要；不把秘密写入字面Profile。
JSON framing及Accept／MCP-Session-Id／MCP-Protocol-Version／Last-Event-ID由传输拥有，
宿主不得覆盖。远端 Session ID 只驻留在持有它的 Transport 内存中，即使启用会话复用，也不会写入 Run 或发布定义。

默认每消息1 MiB、整个操作8 MiB；消息可设1–16777216字节，操作必须覆盖消息且
不超过67108864字节。操作额度包括发送JSON及消费的响应字节；清理不采纳响应正文。
接受有限UTF-8 JSON，拒绝重复键／surrogate／非有限数字／错RPC ID及错误结果。
SSE事件、注释和多行data同样有界，CRLF完整计量；整个操作合计最多100条额外消息，ping可回复，其余服务端请求
明确拒绝，不执行sampling／elicitation等隐藏能力。

调用方取消或超时不证明远端业务已停止。原Source和ambient线程归属保留实际socket、
response、Client退出；关闭停止准入并排空，可取消后再次等待。timeout默认30秒，
范围(0,300]；socket I/O与操作间deadline不是硬墙钟或DNS上限。
HTTP Session DELETE是best-effort，405允许，失败不覆盖已确认回包；实际Client仍须退出。

写操作使用原保留字段与effect key。提交后响应丢失不能解释为未执行：Local按原幂等
恢复规则处理；Temporal保留未知效果，query只核验，不重发原handler，包括idempotent工具。
需要可核验的SDK reconciler或宿主业务回执才能解除等待。恢复不通过新握手偷偷重发写请求。

跨进程 Session 和游标续接、交互 OAuth 与自动发现、旧 HTTP+SSE 端点、resources/
prompts/tasks 以及更广的服务兼容矩阵仍待验证或扩展。
协议参考[官方传输](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports)和
[生命周期](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle)。
[本批验收](../architecture/reviews/2026-10-11-mcp-http.md)记录真实服务／安装／恢复证据。
