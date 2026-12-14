# 受管理工具节点与 MCP

当前维护指南（2026-10-29）。ToolSource 将远程工具装配到现有 Registry；Agent 工具调用与显式图 Tool 节点使用相同的审批、预算、稳定 Action、效果核验和独立回执采纳。默认实现是 POSIX MCP stdio；Python 3.11+，无需新增依赖或模型密钥。

## 1. 安装后直接运行

```sh
relf init my-mcp-agent --template mcp
cd my-mcp-agent
python -m agent_app --value 3 --command-id first-change
relf --db .ralf/runs.sqlite --format text inspect RUN_ID
# 核对参数后，复制 inspect 输出的批准命令
relf --db .ralf/runs.sqlite --factory agent_app.runtime:create_engine resume RUN_ID
```

将 RUN_ID 换成提交返回的 ID。模板包含一个真实的离线 MCP 子进程和独立 SQLite 业务回执库。它按框架注入的 effect_key 去重，写操作需要审批；重新提交相同命令返回原 Run。它验证工具链路，不验证模型任务质量或所有外部 MCP 服务。

## 2. 无模型的异步业务节点

```python
import asyncio
from relf_agent import (
    GraphNode,
    GraphWorkflowSpec,
    LocalEngine,
    SQLiteStore,
    ToolRegistry,
    ToolSpec,
    ValueRef,
)


async def read_order(arguments, context):
    # Replace with an actual async service call.
    return {"order_id": arguments["order_id"], "state": "ready"}


tools = ToolRegistry()
tools.register(
    ToolSpec(
        "read_order",
        "Read an order",
        {
            "type": "object",
            "properties": {"order_id": {"type": "string"}},
            "required": ["order_id"],
            "additionalProperties": False,
        },
    ),
    read_order,
)
flow = GraphWorkflowSpec(
    "order",
    [GraphNode("read", tool="read_order")],
    output=ValueRef("read"),
)
with LocalEngine(SQLiteStore(".ralf/order.sqlite"), providers={}, tools=tools) as engine:
    handle = engine.submit(flow, {"order_id": "ORDER-1"}, command_id="read-1")
    print(asyncio.run(engine.drive(handle.run_id)))
```

Tool 节点允许 async 或同步 handler；同步调用走真实线程归属管理。输入必须是匹配 ToolSpec 的 JSON 对象，输出可按节点 Schema 验收。外部结果先保存回执，再采纳并完成节点；完成前崩溃不会再次派发已保存的效果。Tool 节点直接返回工具结果，不制造模型 Action 或会话 assistant 消息。依赖、条件和映射与[静态图](static-workflows.md)一致；可显式配置有限并发，见[并行指南](parallel-workflows.md)。

Tool 节点的外部效果不可藏在纯 Transform 中。未知写效果继续等待核验；取消允许保存迟到证据，但不会执行后继节点。

### 安装后配置异步 Tool 流程

本批维护 SDK 的现有 graph 模板同时导出可编辑的纯工具应用，无需配置占位模型：

```sh
relf init my-tool-flow --template graph
cd my-tool-flow
python -m agent_app.tool_graph --order-id ORD-1 --command-id order-1
python -m agent_app.tool_graph --order-id ORD-1 --command-id order-1
python -m agent_app.tool_graph --order-id ORD-2 --command-id order-2 --submit-only
relf --db .ralf/tool-graph.sqlite --factory agent_app.tool_runtime:create_engine --format text inspect RUN_ID
relf --db .ralf/tool-graph.sqlite --factory agent_app.tool_runtime:create_engine resume RUN_ID
```

`RUN_ID` 使用第三条应用命令返回的 ID。前两条命令复用同一 Run；新订单使用新 command_id。默认执行 lookup → stock 两个 async Python Tool，结果包含 order_id、sku 和 available，成功消耗2个 execution credits，model_actions 为0。它们是只读订单／库存夹具，没有真实网络、业务写入或模型质量结论。原 graph 模板的 `python -m agent_app` 路径保持。

- `tool-graph.json` 使用原节点、依赖与 InputMap；可修改有限图及输出 Schema。
- `tool-runtime.toml` 显式声明 `providers = {}`，通过已注册的 `order-fixture` 工厂装配工具。省略 providers、错误类型仍拒绝；实际 Agent／混合图需要有效 Provider，不能隐式回退到离线模型。
- `agent_app/tool_runtime.py` 是普通可编辑应用。替换两个 async 函数接入自己的业务接口；同步注册工厂仅装配工具，不打开异步客户端。真正需要异步构造／关闭的客户端应沿[异步装配](async-assembly.md)的 owned／borrowed 与 abuild 路径管理，不能把 coroutine 当作同步工厂结果。
- 默认两个工具无需审批。首次提交前，在新项目中将 requires_approval 设为 true，即可用 inspect 的批准命令逐个审批；重复批准返回原回执。已有 Run 的配置与代码不得改写：新增 Profile／工具版本，保留原版本及恢复工厂。

`AgentLimits` 约束其所属 Agent，直接 Tool 节点不产生 Agent 决策；原 Workflow credits、工具 Schema、授权、审批及效果协议继续适用。改成写工具时需明确 effect、版本和下游幂等／核验能力；已保存回执的恢复不重新派发，尚无结果的未知写等待核验，取消后不启动后继。独立的 async 进程崩溃测试核对 Action、effect_key、attempt ID 与摘要保持，仅执行业务一次。

排障时保留应用返回的 run_id，用相同 `--db` 执行 `relf ... inspect RUN_ID` 查看 error、budget、pending 与原工厂恢复命令。示例的简短 JSON 不替代诊断视图。`failed` 且 budget_exceeded 表示原额度不足；相同 command_id 的原请求不会因新预算或新配置被改写。返回码2且没有 Run ID 时先检查 tool-runtime.toml 中必填 providers 和布尔 requires_approval；返回码2本身不证明提交从未受理。definition_mismatch 需要恢复原 Profile／工具实现，不应删除版本固定检查。

此空 Provider 配置只扩展 Local 装配；TemporalProfile 仍要求非空 Provider，本批不增加 Temporal 直接 Tool 节点支持。原 a8 包不会生成这些新增文件；[本批制品与验收](../architecture/reviews/2026-10-29-model-free-local-tools.md)单独记录。

## 3. 选择性接入 MCP 工具

宿主可使用 [MCPContentSource](mcp-http.md#读取-mcp-资源与提示模板)
读取资源和提示模板，也可将固定条目接入原只读工具及审批。

```python
from relf_agent import (
    MCPStdioTransport,
    MCPToolSource,
    ToolPolicy,
    ToolRegistry,
    register_tool_source,
)


async def build_tools(peer_command):
    source = MCPToolSource(
        MCPStdioTransport(
            peer_command,
            version="business-server-1",
            timeout=30,
            # env={"PATH": "/usr/bin:/bin", "SERVICE_TOKEN": "..."},
        )
    )
    tools = ToolRegistry()
    names = await register_tool_source(
        tools,
        source,
        policies={
            "lookup_order": ToolPolicy(
                "1",
                effect="read_only",
                requires_approval=False,
            )
        },
        prefix="orders_",
    )
    return tools, names
```

### 用 Profile 接入 MCP stdio

`mcp-stdio` 工厂适用于 Local 和 Temporal 的异步装配。以下工具定义可作为
`components.tools` 的配置。宿主提供 argv，`cwd` 相对于 Profile 目录解析。
`env_from` 只声明环境变量的映射，装配时读取宿主值。默认额外传给子进程的宿主变量是
`PATH`。必需变量缺失时，装配报告变量名。

```json
{
  "adapter": "mcp-stdio",
  "config": {
    "servers": [
      {
        "command": ["/opt/agents/bin/python", "/opt/agents/orders_server.py"],
        "version": "orders-v1",
        "protocol_version": "2026-07-28",
        "prefix": "orders_",
        "env_from": {"SERVICE_TOKEN": "ORDERS_SERVICE_TOKEN"},
        "policies": {
          "lookup_order": {
            "version": "lookup-v1",
            "effect": "read_only",
            "requires_approval": false
          }
        }
      }
    ]
  }
}
```

SDK 也可在 `MCPStdioTransport` 设置 `protocol_version="2026-07-28"`。
每个新子进程先通过 `server/discover` 确认固定版本与能力，再分页发现工具，调用前
核对固定描述。资源读取、提示模板和与原调用关联的进度沿用同一接口。工具 Schema
只允许本地引用。省略 `protocol_version` 使用原握手式协议。

新版请求取消或超时后，传输尝试通知原请求 ID，并关闭子进程输入，必要时终止进程组。
装配关闭会等待实际进程退出，运行中的写效果仍由原 Action 核验。直接装配时，调用方
可以用 `await transport.aclose()` 关闭 Transport。
[MCP stdio 规范](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/stdio)

需要观察目录更新时，可在新版 Transport 上[订阅变更](mcp-http.md#订阅工具与资源目录变更)。
已提交的 Run 继续使用原工具定义。

peer_command 是明确的 argv，例如 `["/absolute/python", "/absolute/server.py"]`；不经过 shell。默认仅传入 PATH，所需凭据通过显式 env 提供；不要把秘密放入 command 参数。工作目录在构造时固定，行为版本需要反映服务、依赖和影响行为的配置变化。身份只记录环境字段名，密钥值不进入 Manifest；换密钥导致行为变化时也需要更新版本。

可以把返回的工具名加入 AgentSpec.tools，或者直接使用 GraphNode(tool=...)。注册只接入 policies 中明确选择的工具；同名冲突、缺失工具或无效策略会使整批注册失败。描述、输入／输出 Schema、宿主策略和源身份固定在工具 Manifest。

远端 annotations 不能授权。ToolPolicy 默认 `unqueryable_write`、审批开启、cost=1；可信宿主显式确认读操作后才能选择 read_only。`queryable_write` 需要自定义 reconciler。`idempotent_write` 需要 effect_key_argument，且下游服务必须真正按这个参数去重：

```python
policy = ToolPolicy(
    "1",
    effect="idempotent_write",
    requires_approval=True,
    effect_key_argument="request_id",
)
```

保留参数必须是远端 Schema 中声明的 string 属性。框架从调用方 Schema 移除它，拒绝调用方伪造，并注入 InvocationContext.effect_key。此默认映射要求平坦 object 根 Schema；带根级条件、引用或属性数量约束的 Schema 需要使用自定义 Source 做明确映射。

## 在一个 Profile 组合多个工具来源

Local 和 Temporal 都可以通过 `tools/bundle` 组合已登记的 Python、MCP、
HTTP 和 CLI 工具工厂。把各自的普通声明放入 `components.tools.config.sources`。
例如先在宿主的 `ComponentRegistry` 中注册一个名为 `business-python` 的
工厂，再与 MCP 工厂一起使用。

```json
{
  "adapter": "bundle",
  "config": {
    "sources": [
      {"adapter": "business-python"},
      {
        "adapter": "mcp-http",
        "config": {
          "servers": [{
            "url": "https://mcp.example.com/mcp",
            "version": "business-v1",
            "prefix": "ops_",
            "policies": {
              "lookup": {"version": "1", "effect": "read_only", "requires_approval": false}
            }
          }]
        }
      }
    ]
  }
}
```

工具名须唯一。可在公开名称冲突的源声明中设置各自的前缀。已声明的
HTTP、CLI、MCP 和 A2A 工具名可在纯预检时检查，动态工厂列出的名称在装配时检查。
原生 A2A 委派可直接使用[同一 Profile 工具配置](http-events.md#configure-a2a-delegation-in-a-profile)。
任一来源失败，Builder 按原生命周期逆序关闭已拥有资源。如果所有工厂都
是同步的，普通 Local `build` 即可。异步来源使用 `abuild`。一个 bundle
允许 1 到 32 个独立来源。受管理 Codex 工具继续使用自己的 Profile 声明。

SDK 可把单独创建好的注册表组合为一个注册表。原处理器、版本、审批、
用量预算和核验器都随原工具登记保留。

```python
from relf_agent import ToolRegistry

tools = ToolRegistry.combine(python_tools, mcp_tools, http_tools)
```

组合注册表借用原工具及其连接。直接使用 SDK 时，由原宿主负责清理这些资源。
Agent 的工具列表与 Workflow 节点使用最终登记的名称。

### 在 Profile 中选择发布给下游的工具结果

在 `bundle` 的 `config` 中，与 `sources` 并列填写 `output_policies`。
键对应登记后的工具名，包含来源声明的前缀。下面的配置先验证原 HTTP
查询结果包含字符串 `reservation_id`，再向模型或后继节点发布该字段。

```json
{
  "output_policies": {
    "ops_lookup": {
      "schema": {
        "type": "object",
        "properties": {"reservation_id": {"type": "string"}},
        "required": ["reservation_id"]
      },
      "projection": {
        "kind": "object",
        "fields": {
          "reservation_id": {"kind": "ref", "path": ["reservation_id"]}
        }
      },
      "on_reject": "fail"
    }
  }
}
```

Local 和 Temporal 都复用 `ToolOutputPolicy`。配置至少提供 `schema` 或
`projection`。默认 `on_reject` 为 `fail`，也可选择 `replace`，发布固定的
`{"error":{"code":"guardrail_rejected"}}`。拼错工具名、或工具工厂已经登记
同名输出策略时，装配会报错。规则随 Release 固定，更新规则后为新任务
使用新的 Profile 版本。原审批和效果回执仍可用于核验；工具进度、授权的
Action 明细和效果记录可能含有原始字段。[结果发布契约](harness-guards.md#工具输出发布策略)

## 从 OpenAPI 导入选定的 HTTP 工具

`openapi-http` 将 OpenAPI 3.0／3.1 中显式选定的操作转换为现有
`http-json` 工具。下面以 GET 为例。把声明放入 Local 或 Temporal
Profile 的 `components.tools`，也可作为工具 bundle 的一个来源。

```python
import json
from pathlib import Path

from relf_agent import compile_openapi_http

options = {
    "document": json.loads(Path("inventory.openapi.json").read_text(encoding="utf-8")),
    "base_url": "https://inventory.example/v1",
    "version": "inventory-1",
    "prefix": "inventory_",
    "operations": {
        "lookup": {
            "effect": "read_only",
            "path_arguments": {"team": "support"},
        },
    },
}

components = {"tools": {"adapter": "openapi-http", "config": options}}
compiled = {"adapter": "http-json", "config": compile_openapi_http(**options)}
```

在这个例子中，原始 `operationId` 是 `lookup`，导入后登记为
`inventory_lookup`。若声明路径为 `/teams/{team}/lookup`，宿主在装配时固定
`{team}`，工具调用只填写已声明的查询参数。文档中的 `servers` 不参与
请求地址选择。为每个选中操作显式确认 `effect="read_only"`，审批默认开启。
Temporal 静态图直接调用此工具时使用原 `enable_workflow_tools` 执行选项。
根 Run 上可发现待审批项，审批提交给该待办引用的原节点 Run。

路径也可同时包含宿主固定值和调用方输入。若声明路径为
`/teams/{team}/lookup/{ticket}`，保留 `path_arguments={"team":"support"}`，
并在 `lookup` 的选项中添加 `path_inputs=["ticket"]`。此时 `ticket` 成为
工具的必填输入，保留原字符串或整数 Schema。字符串 ID 最长 128 个 ASCII
字符，只使用字母、数字、下划线、连字符、点和波浪号，并以字母、数字、
下划线或连字符开头。请求地址中的域名和其他路径段继续由原配置固定。

手写 `http-json` 工具也可使用带整段占位符的 `url`，通过
`path_parameters={"ticket":"ticketId"}` 将输入 `ticket` 映射到 `{ticketId}`。
路径参数、查询参数和写入请求体分别编码。原 Action 会保存用于恢复的参数，
待审批和已经批准的调用继续使用同一个路径和查询配置。

导入保留路径级查询参数和操作级覆盖，支持标量查询参数、重复键标量数组和
`200 application/json` 响应 Schema。可使用非递归的本地
`components.parameters`、`components.responses` 和 `components.schemas`
引用。装配前会校验选定操作、路径绑定、查询序列化方式和引用。工具的输入、
响应校验、审批、取消和重连沿用原 HTTP ToolSource 与运行权威。
[OpenAPI 路径和参数契约](https://spec.openapis.org/oas/v3.1.1.html#parameter-object)

### 导入对象筛选条件

使用 `style: deepObject` 和 `explode: true` 声明对象查询参数。工具调用可传
`{"filter":{"state":"ready","active":true}}`，HTTP 层将它编码为
`filter%5Bactive%5D=true&filter%5Bstate%5D=ready`。GET 和 JSON 写操作使用同一
规则，写操作的正文和幂等键继续按原声明编码。[OpenAPI 查询序列化](https://spec.openapis.org/oas/v3.1.1.html#style-values)

对象参数需显式列出标量属性，可声明必填字段。导入后的 Schema 拒绝空对象和
额外字段。嵌套对象、数组属性、开放字段或同名查询命名空间会在装配时被拒绝。
手写 `http-json` 配置可用
`query_parameters={"filter":{"name":"filter","style":"deepObject"}}`，其工具输入
Schema 应将 `filter` 声明为 `additionalProperties: false` 的平面对象。

### 导入受审批的 JSON 写入

`openapi-http` 也能导入显式选定的 POST、PUT 和 PATCH。下面的操作声明可
追加到同一 Profile 的 `operations`。审批默认开启。

```json
{
  "update_ticket": {
    "effect": "idempotent_write",
    "path_inputs": ["ticket"],
    "effect_key_argument": "request_id"
  }
}
```

该声明使用 OpenAPI 中的 JSON 对象请求体。宿主保留地址与固定路径段，调用方
提供显式开放的路径值与业务字段。路径值只参与地址渲染。幂等写入使用请求体
Schema 中声明的字符串字段 `request_id`。框架从原 Action 注入该字段并将其
排除在调用方 Schema 之外，下游服务负责按这个键去重。

写入只接受声明的同步成功响应。可声明 `200`、`201` 的同形 JSON 回执，或
单独声明空响应 `204`。其他响应进入原作用判定流程。对需人工核验的接口可
声明 `unqueryable_write`，在确认到账后用原 Action 登记核验证据。
Temporal 写入使用原 PostgreSQL 效果账本与既有恢复选项。
[OpenAPI 请求体契约](https://spec.openapis.org/oas/v3.1.1.html#request-body-object) · [HTTP 状态语义](https://www.rfc-editor.org/rfc/rfc9110.html#name-202-accepted)

#### 导入带查询参数的写入

OpenAPI 在同一写操作的 `parameters` 中声明 `in: query`，即可将例如
`dryRun` 或 `api-version` 加入工具输入。路径级参数也可由操作级同名参数
覆盖。必填性和标量类型沿用声明。标量数组按重复参数名编码，例如
`tag=a&tag=b`。调用所需的路径参数、查询参数、JSON 正文字段与保留的
Action 幂等键应使用不同名称。查询值会随原业务参数进入审批和恢复；
执行时发送到查询串。[OpenAPI 查询序列化](https://spec.openapis.org/oas/v3.1.1.html#style-values)

#### 将作用键发送到请求头

如果 API 在 HTTP 请求头去重，在选定操作中声明 `effect_key_header`。
OpenAPI 对应参数使用 `in: header`、`schema: {"type": "string"}` 和默认的
`simple` 序列化。以实际服务的要求选择 `structured`（带引号的 Structured
Field String）或 `raw`（原文）。

```json
{
  "update_ticket": {
    "effect": "idempotent_write",
    "path_inputs": ["ticket"],
    "effect_key_header": {"name": "Idempotency-Key", "format": "structured"}
  }
}
```

宿主固定请求头名称和编码，并以大小写无关的方式与 OpenAPI 声明匹配。
审批只展示路径值和业务字段。执行时，原 Action 的作用键只进入指定请求头。
编译时会拒绝同时选择请求体作用键、同名固定头、认证与传输保留头，以及
未选中的请求头参数。恢复仍需下游在原作用键上去重。
[OpenAPI 请求头参数](https://spec.openapis.org/oas/v3.1.1.html#parameter-object) · [Idempotency-Key 草案](https://datatracker.ietf.org/doc/html/draft-ietf-httpapi-idempotency-key-header-09#section-2.1)

### 导入无请求体的 DELETE

为选定的 DELETE 操作声明路径、查询参数，以及 JSON `200` 或单独的空
`204` 响应。OpenAPI 操作省略 `requestBody`。在同一个
`openapi-http` 配置的 `operations` 里添加删除操作的策略。

```json
{
  "delete_ticket": {
    "effect": "idempotent_write",
    "requires_approval": true,
    "path_inputs": ["ticket"],
    "effect_key_header": {"name": "Idempotency-Key", "format": "raw"}
  }
}
```

上例要求 OpenAPI 声明同名的字符串 header 参数，且业务服务按该键去重。
审批展示路径和查询参数。执行时由原 Action 将作用键注入请求头，请求无正文。
使用 `HTTPToolSource` 直接声明时，显式固定 `success_statuses`，
接受空 `204` 时同时设置 `allow_empty_204=True`。

若业务端没有效果键协议，选择 `unqueryable_write` 并省略 header 绑定。
响应丢失后保留待核验状态，业务核验使用原 Action。已配置效果键的操作可按原
幂等策略恢复，使用同一键。仅接受已明确声明的成功状态，`202` 不确认删除效果。
[HTTP DELETE 语义](https://www.rfc-editor.org/rfc/rfc9110#section-9.3.5)

## 按请求减少发送给模型的工具

为有较多已授权工具的 Agent 可显式启用 `TaskToolSelectionHarness`。它按当前
Agent 节点的原始任务，在已授权的工具名称和描述中按词项相关性排序。RAG、记忆、
摘要和后续反馈仍然传给模型。配置的
`always_include` 在已授权范围内优先保留。没有匹配词时使用原声明顺序。
默认最多提供 8 个工具，可设为 1 到 64。工具协议和输入 Schema 沿用原注册。
这一过程在准备请求时完成，无额外模型调用。

SDK 可向运行时提供 `TaskToolSelectionHarness(max_tools=6,
always_include=("ops_lookup",))`。Local 和 Temporal Profile 使用同一声明，
放入 `components.harness`。

```json
{
  "adapter": "task-tools",
  "config": {"max_tools": 6, "always_include": ["ops_lookup"]}
}
```

引擎采用模型决策时检查原请求中的工具集合。模型提议了本轮未提供的工具，
会留下原模型回执并拒绝执行。通过筛选的工具继续执行已有授权、审批、
预算与核验流程。恢复按原请求与回执验证，工具描述的筛选也适用于工作流内
使用该 Harness 的 Agent。多步任务的关键工具可通过 `always_include`
显式保留。普通 Harness 继续按各自原有契约执行。

已有的 `LexicalToolSelectionHarness` 和 `lexical-tools` 继续按最近用户消息排序。
已有 Run 通过原配置恢复。要在新 Run 上使用按任务筛选的行为，请更新 Profile 版本
并选择 `task-tools`。

### 按已确认结果选择下一轮工具

如果任务先查发票，再按结果验证账本，可在工具额度为 1 时使用
`FollowUpToolSelectionHarness(max_tools=1, followups={"get_invoice": ["validate"]})`。
Local 和 Temporal Profile 在 `components.harness` 使用同一声明。

```json
{
  "adapter": "followup-tools",
  "config": {
    "max_tools": 1,
    "followups": {"get_invoice": ["validate"]}
  }
}
```

首轮按原始任务排序。后续在同一个 Agent 节点检查最近一条原工具消息及对应的
已确认 Action。候选依次取 `always_include`、声明的后续工具、原词项排序。
工具结果中的文本和模型提案不参与规则选择。拒绝审批、参数纠正反馈或被替换的
工具结果回到原任务排序。

先将所需工具登记到 Agent 的有效工具集合。筛选只在这个集合里取候选，
审批、实际执行、结果发布和恢复沿用原 Action。重连时从原 Local 状态或
Temporal History 选择，规则随 Release 固定。此入口适合工具额度较小的
分步业务链。[LangChain 的动态上下文示例](https://docs.langchain.com/oss/javascript/langgraph/thinking-in-langgraph)

## 审批拒绝后的模型反馈

普通模型工具可以配置 `approval_rejection="model_feedback"`。配置固定到工具
Manifest；工具必须启用审批。默认 `"fail"` 会在拒绝后结束当前 Agent Run。

```python
from relf_agent import ToolRegistry

tools = ToolRegistry()


@tools.tool(
    effect="read_only",
    requires_approval=True,
    approval_rejection="model_feedback",
)
async def read_case(case_id: str) -> str:
    return {"A-101": "Review pending"}.get(case_id, "Case unavailable")
```

使用 `ToolSpec` 注册时可以传入同名参数。批准仍执行原工具。拒绝后，原
Action 的状态是 `failed`，记录 `approved=False` 与 `approval_feedback=True`。
拒绝不产生尝试、效果回执或工具执行额度消耗。重新提交同一审批命令会取回原回执。
Agent 收到与原始工具调用 ID 成对的固定反馈
`{"error":{"code":"approval_rejected"},"executed":false}`，可在剩余额度内解释结果
或提出替代方案。即使模型再次提出相同参数，也会创建需独立审批的新 Action。

自定义工具源和通过 SDK 接入的 MCP 工具可在 `ToolPolicy` 上设置同名选项。
声明式 Profile 可将这段策略放在 HTTP／CLI 工具的 `policy`，或 MCP HTTP 的
`policies.<工具名>` 下。Local 和 Temporal 使用同一策略格式。

```json
{
  "version": "1",
  "effect": "read_only",
  "requires_approval": true,
  "approval_rejection": "model_feedback"
}
```

在类型化交接中，接收方可根据拒绝反馈向已授权的成员交接，例如转入人工复核；
发往该成员的参数仍需通过接收方 Schema 校验。

此配置用于 Local 和 Temporal 的模型工具调用，包括编排中运行的 Agent。
无模型的直接工具节点沿原拒绝路径结束，受委托的 Coding 工具沿各自原生审批协议。
Temporal 的新绑定需要支持此配置的 Worker。省略此配置时，原工具 Manifest 保持兼容。

## 按工具参数决定是否审批

将 `approval_exemption` 加入已启用审批的工具，只有有效参数匹配该 JSON Schema
的调用才可直接派发。其余调用仍等待原 Action 的批准或拒绝。建议在规则中明确
列出必需字段，使缺少字段的参数无法匹配。

```python
@tools.tool(
    effect="read_only",
    requires_approval=True,
    approval_exemption={
        "type": "object",
        "properties": {"classification": {"const": "public"}},
        "required": ["classification"],
    },
)
async def read_report(report_id: str, classification: str) -> str:
    return await lookup_report(report_id, classification)
```

直接登记 `ToolSpec` 时，将同一字段写到 `config.approval_exemption`。
HTTP／CLI 的 `policy`、MCP HTTP 的 `policies.<工具名>` 和 SDK 的
`ToolPolicy` 都支持同名字段。规则是只含本地引用的有界 Schema，在原
Release 固定。运行时先完成输入校验和默认参数填充，再用已采纳的参数判定。
例如，默认分级为内部的报告请求也需要批准。

Local 和 Temporal 的 Agent 工具与直接 Tool 节点都支持此规则。已经接受的
Run 按原规则恢复，扩大豁免范围需要新配置和新 Run。审批拒绝反馈可用于仍需
审核的模型工具调用。Coding、独立节点执行器和补偿写入继续使用各自的审批约束。
已产生的审批请求始终使用原 Action 和回执完成。Temporal 应部署支持该规则的 Worker
来运行选定 Release。

## 工具参数不符合 Schema 时重新提议

为 Agent 设置 `max_argument_corrections=1`，允许模型收到校验反馈后重新选择工具
及填写参数。Python SDK 的 `AgentSpec` 和 Profile 的 Agent 定义使用同一字段，
有效值为 0 至 3，默认值为 0。

```python
agent = AgentSpec(
    "payments",
    "Use the payment tool only when the amount is known.",
    ("transfer",),
    max_argument_corrections=1,
)
```

当已提供给模型的工具参数是 JSON 对象、但不符合原工具 Schema 时，Local 和
Temporal 保留原模型响应，整批调用都停在创建工具 Action 之前。反馈列出出错
的工具名，模型可在下一轮重新提议。未授权、未提供的工具及重复调用 ID 仍直接
失败。工具适配器的解析错误和执行错误继续使用各自的处理规则。

每次纠正都占用原 Agent 决策限额和模型调用预算。纠正后的新调用照常校验、审批
并执行。重连沿用已保存的校验反馈和审批状态，Temporal 需要运行支持该选项的
Worker。

## 4. 独立替换与生命周期

ToolSource 的 identity 是非空 JSON，list_tools 与 call_tool 是 async：

```python
from relf_agent import ToolDescriptor


class OrdersSource:
    identity = {"kind": "orders-source", "version": "1"}

    async def list_tools(self):
        return (
            ToolDescriptor(
                "lookup_order",
                "Read order state",
                {
                    "type": "object",
                    "properties": {"order_id": {"type": "string"}},
                    "required": ["order_id"],
                    "additionalProperties": False,
                },
            ),
        )

    async def call_tool(self, descriptor, arguments, context):
        return {"order_id": arguments["order_id"], "state": "ready"}
```

自定义 Source 可接 HTTP、RPC 或其他协议。宿主管理来源对象和借用连接。托管执行器在发起工具调用和检查效果回执时，均校验原登记的来源身份。核验期间若身份变化，执行权威保留待核验的 Action，恢复原来源后可以重试核验。同步核验仍在受跟踪的工作线程执行，异步核验沿用原调用模式。输入和结果必须是有限 JSON。影响隐藏依赖的改变需要更新来源版本或配置。

通过 [ToolSource 适配检查](tool-source-adapter-contracts.md) 可验证选定工具的
注册、参数边界、审批与原回执恢复。

MCPTransport 则负责 `async request(method, params, *, expected_tool=None) -> dict`。tools/call 前必须校验 expected_tool；默认 stdio 在同一会话中重新发现并比对固定描述；tools/list 会在该会话内消费所有分页，返回完整的有界工具列表，避免临时游标跨会话失效。自定义传输也需要落实同等行为、身份和关闭契约。MCP HTTP 默认使用每操作独立会话，可显式启用[同 Scope 会话复用](mcp-http.md#在发现和多次调用之间复用会话)和[单条响应续接](mcp-http.md#续接中断的-post-响应流)。受保护的 MCP HTTP 端点支持[服务间 OAuth Client Credentials](mcp-http.md#服务间-oauth-鉴权)。跨进程会话续接和交互 OAuth 仍待实现。

stdio 每次操作启动独立会话，按 initialize → initialized → tools/list 或 tools/call 执行，结束时终止进程组并回收直接子进程。操作在框架跟踪的真实 worker 中运行；取消 asyncio Task 不能提前释放 Coordinator，服务退出前按[关闭指南](recovery-guide.md)等待真实工作结束。这是可信进程管理，未提供沙箱隔离。

默认限制：256 个工具、32 页、每条 JSON-RPC 消息 1 MiB、每个响应最多 100 条额外消息；整体超时大于 0 且不超过 300 秒。支持四个明确协议版本；ping 可响应，sampling／elicitation 等服务端请求返回不支持。结果保留 MCP content／structuredContent；isError、协议错误和输出 Schema 不符不会被视作成功。无自动写重试。

## 5. 兼容与后续能力

原 Agent／顺序 Workflow／Graph v1 的声明、默认身份和回执保持兼容。包含 Tool 节点的计划使用 v2；没有 Tool 的计划保持 v1。旧运行时会拒绝 v2，不能把历史任务在执行中迁移成新计划。生成的 MCP 工程以服务脚本摘要固定默认 peer 版本，修改脚本后需保留旧实现才能继续旧 Run。

本增量是 G2 工具路径的一部分。并行、动态 Plan、ChildRun／团队、MCP HTTP／OAuth／资源／提示、持久连接、CLI 沙箱、分布式执行与真实模型质量仍按[实现清单](implementation-status.md)交付。AgentScope 的组件组合和资源边界提供了参考，源码独立实现；这不表示整体能力已经达到 AgentScope。

[只读Workspace](workspace.md)提供文件／内存替换、三项受管理读取工具与async声明；root与caps由宿主固定，所有Action仍沿原执行权威。

工具源可选实现纯同步validate_tool_policy(descriptor, policy)；原注册路径仅接受完成后的None并在发布handler前拒绝惰性返回。Workspace源据此固定read_only，仍保留原PolicyGate／审批／效果协议。
## Local Agent 并发读取

同一轮模型返回多个工具调用时，Local Agent 可以并发执行已声明并发安全的
异步只读 Python 工具。顺序 Workflow 的当前 Agent 步骤使用同一配置，覆盖
独立 Run、Session Turn，以及由 Team 或动态 Workflow 管理的子 Run。
工具注册时在 `ToolSpec.config` 或
`ToolRegistry.register_function(..., config=...)` 中设置
`{"relf_parallel_safe": True}`，执行策略设置并发上限。

```toml
[profiles.components.execution_policy]
adapter = "local-bounded"

[profiles.components.execution_policy.config]
max_parallel_read_tools = 4
```

SDK 可传入 `LocalExecutionPolicy(max_parallel_read_tools=4)`。每个 Run 的
有效范围为 1–32，默认是 1。并发只覆盖当前步骤待执行队列中连续
满足条件的读取。审批、写入、同步工具、外部 ToolSource、自定义授权或
自定义 ToolExecutor 继续走原串行路径。

每个调用仍有独立 Action、Attempt、额度和回执，下一轮模型按原调用顺序
收到结果。取消时，已启动的读取先退出，后续读取停止派发。某次读取结果未知时，
宿主可以恢复最早未解决的调用；已经保存的其他读取回执可继续使用。
应用应仅对允许并发访问共享客户端和资源的工具设此标记。

新顺序 Run 在原 Release 固定此调度规则。嵌套顺序 Workflow 继承父级
Release 的并发资格。升级前提交的顺序 Run 和旧父 Run 后续派发的顺序
子 Run 继续串行。从动态 DAG 检查点分支时，沿用源 Run 的调度规则。
会话取消仍等待原读取退出，下一步骤在前一步的结果和审批完成后开始。
Workflow 直接工具节点沿原编排并发。
scoped Temporal 使用自己的发布声明。
[Temporal 配置](temporal-execution.md#temporal-agent-同轮并发读取)
