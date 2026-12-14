---
title: Integrations & extensions
description: Connect models, MCP, HTTP, CLI tools, workspaces and skills while retaining the existing execution protocol.
locale: en
slug: integrations
sources: [docs/model-adapters.md, docs/managed-tools.md, docs/mcp-http.md, docs/http-tools.md, docs/cli-tools.md, docs/workspace.md, docs/workspace-writes.md, docs/skills.md, docs/sandbox.md, docs/extending.md, docs/agent-stream-updates.md]
---

## Choose the integration boundary

| Existing capability | Integration | What the application defines |
| --- | --- | --- |
| Python business function | `ToolRegistry.tool` / `register_function` | Argument schema, effects, version, approval and reconciliation |
| MCP tool service | `MCPToolSource` with stdio or HTTP transport | Selected tools, fixed targets, credentials, policies and cleanup |
| Business HTTP JSON endpoint | `HTTPToolSource` | Fixed URL, GET/POST/PUT/PATCH, schemas, response bounds and effect semantics |
| Trusted local CLI | `CLIToolSource` | Fixed argv, JSON input/output, environment and process lifetime |
| File references | Workspace and managed file tools | Fixed root, relative paths, scope and read limits |
| Reusable operating instructions | Skill catalogs and managed loading | Allowed skills, versioned content, sources and tool permissions |

Tools still run through registration, authorization, approval, actions and receipts. The trusted host configures endpoints, executables and directories rather than allowing the model to choose arbitrary targets. See [models and tools](/en/docs/models-tools/) for Python registration.

## Choose a model protocol

| Protocol family | Existing entry points | Selection notes |
| --- | --- | --- |
| Chat Completions compatible | `OpenAIChatProvider` / `chat-completions` | Explicit model, base URL and parameters; verify each endpoint |
| OpenAI Responses | `openai-responses`, plus a reasoning continuation adapter | Text and client-function subsets; reasoning state needs dedicated continuation configuration |
| DeepSeek | `deepseek-chat` / `deepseek-thinking` | Select non-thinking or thinking continuation explicitly |
| Anthropic Messages | `anthropic-messages` | Text and client tools; no implied thinking or multimodal support |
| Gemini | `gemini-content` / `gemini-functions` | Text in the former; functions need the dedicated adapter and continuation configuration |

Adapters declare protocol capabilities. Verify your account, region, model, tool round trips and streaming cancellation in your environment. Applications explicitly select models; failures do not silently fall back to offline results or another protocol. Credentials come from the environment or a trusted credential service; profiles retain credential variable names.

The original Provider SSE path supplies temporary display data; tool proposals still require a complete, validated and recorded response. The a21 SDK can explicitly combine `StreamedModelProvider` and `StreamUpdatePolicy` to record bounded display updates in original Run events. This does not provide token-level model resumption. See the [model adapter guide (Chinese)](repo:docs/model-adapters.md).

## Run a real offline MCP tool

The MCP starter starts a local subprocess service and uses a separate SQLite business-receipt database. It needs no model key. The current stdio path requires an environment with POSIX process management.

```bash
relf init my-mcp-agent --template mcp
cd my-mcp-agent
python -m agent_app --value 3 --command-id first-change
relf --db .ralf/runs.sqlite --factory agent_app.runtime:create_engine \
  --format text inspect RUN_ID
```

Replace `RUN_ID` with the submitted run ID. Inspect the tool, arguments and digest, execute the approval command printed by `inspect`, then resume:

```bash
relf --db .ralf/runs.sqlite \
  --factory agent_app.runtime:create_engine resume RUN_ID
```

The sample business service deduplicates with the framework-injected `effect_key`. An identical submission retrieves the original run. This verifies local integration, approval and receipts, rather than compatibility with every MCP service or model task quality.

### Handle a form requested by an MCP tool

With `MCPToolSource(wire, durable_forms=forms)` configured explicitly, a supported tool call can enter `waiting_input` on the original Run. Reply with the original `pending_id`, `target_digest` and a command ID, then continue the original call. Temporal requires a PostgreSQL EffectJournal and the default Python ToolExecutor. Deployment admission and tool streaming have separate restrictions. [Local and Temporal setup and continuation (Chinese)](repo:docs/mcp-http.md#在-local-run-等待-mcp-表单)

## The host chooses external-tool policies

`register_tool_source` registers only tools explicitly selected in `policies`. Remote descriptions and annotations cannot grant permissions. `ToolPolicy` starts with conservative write and approval defaults; declare `read_only` only after confirming the actual behavior.

- **Idempotent writes:** the downstream system must genuinely accept and deduplicate the stable effect key. Declaring a category alone is insufficient.
- **Queryable writes:** provide a reconciler through the SDK to query the original effect. Reconciliation must not silently execute the operation again.
- **HTTP:** fixed GET queries or POST, PUT and PATCH with JSON bodies. The host sets the endpoint, method and headers.
- **CLI:** a fixed program and argv, with no implicit shell. Process management alone does not provide sandbox isolation.
- **MCP HTTP:** the implemented JSON/POST SSE subset does not imply OAuth, resources, prompts or tasks support.

A timeout or cancelled wait does not prove the remote operation stopped. Follow [reconciliation and recovery](/en/docs/recovery/) for uncertain effects, and wait for actual calls and connections to finish.

## Fixed HTTP GET and query parameters

`HTTPToolSource` still defaults to POST. The a21 SDK also supports explicit `method="GET"` and parameter mapping. This async startup factory is a configuration example: replace the fixed endpoint with your trusted service and confirm read-only semantics before calling it and injecting the returned tools:

```python
from relf_agent import HTTPToolSource, ToolDescriptor, ToolPolicy, ToolRegistry, register_tool_source

async def build_search_tools():
    tools = ToolRegistry()
    source = HTTPToolSource(
        ToolDescriptor("search", "Search records", {
            "type": "object",
            "properties": {"query": {"type": "string"}, "tags": {
                "type": "array", "items": {"type": "string"}, "minItems": 1}},
            "required": ["query"], "additionalProperties": False,
        }),
        "https://your-business.example/search",
        version="search-v1", method="GET",
        query_parameters={"query": "q", "tags": "tag"},
    )
    try:
        await register_tool_source(tools, source, policies={
            "search": ToolPolicy("1", effect="read_only", requires_approval=False),
        })
    except BaseException:
        await source.aclose()
        raise
    return tools, source
```

`{"query": "a b", "tags": ["a&b", "中文"]}` becomes `q=a+b&tag=a%26b&tag=%E4%B8%AD%E6%96%87`. Missing optional mapped arguments are omitted; lists become repeated parameters. GET accepts strings, finite numbers, booleans and nonempty scalar lists. It rejects null, objects, nested/empty lists and unmapped actual arguments. POST, PUT and PATCH reject `query_parameters`.

The fixed URL contains no credentials, query or fragment. Models cannot change its host, path, method or headers. GET sends no body; the original JSON input and encoded query each obey `max_input_bytes`. Keep secrets out of query parameters that services may log. The Source follows no redirects or automatic retries; successful responses must be bounded finite UTF-8 JSON.

Direct registration borrows the Source. Retain the returned source, drain actual execution and close Engine/Runtime before `await source.aclose()`. Profile assembly uses `tools/http-json` with async `RuntimeBuilder.abuild`/`TemporalRuntimeBuilder.abuild` to own Sources. GET does not automatically grant read-only permission or waive approval: the original ToolPolicy still applies. See the [HTTP guide (Chinese)](repo:docs/http-tools.md) for complete JSON/TOML, effect and cleanup contracts.

## Fixed PUT/PATCH and empty 204 responses

The host fixes the method. POST (the default), PUT and PATCH send a byte-bounded JSON body. With `allow_empty_204=True`, an empty HTTP 204 becomes JSON `null` and still goes through output schema validation. An empty 200, an observed invalid body, or invalid 204 framing still fails. This example only declares the source and policy.

```python
from relf_agent import HTTPToolSource, ToolDescriptor, ToolPolicy

ticket_status = HTTPToolSource(
    ToolDescriptor(
        "set_ticket_status", "Set a ticket status",
        {
            "type": "object",
            "properties": {
                "status": {"enum": ["resolved", "open"]},
                "effect_key": {"type": "string"},
            },
            "required": ["status", "effect_key"],
            "additionalProperties": False,
        },
        output_schema={"type": "null"},
    ),
    "https://your-business.example/tickets/INC-001",
    version="ticket-status-v1",
    method="PATCH",
    allow_empty_204=True,
)
ticket_policy = ToolPolicy(
    "1", effect="idempotent_write", requires_approval=True,
    effect_key_argument="effect_key",
)
```

When the receiving service deduplicates the stable `effect_key`, pass `policies={"set_ticket_status": ticket_policy}` to `register_tool_source`. The SDK injects the original effect key and the caller supplies only `status`. The method, a 204, or a timeout alone gives no proof of the business effect. For an uncertain outcome, inspect the original Run, Action and downstream state using [approval and recovery](/en/docs/recovery/). For JSON/TOML, set `method` and `allow_empty_204` in a `tools/http-json` declaration. See the [HTTP tool guide (Chinese)](repo:docs/http-tools.md) for configuration and close behavior.

## Workspaces, skills and sandboxes

**Workspaces** expose managed reads within a host-selected root and allowed scope. Writes require the corresponding capability and its version/CAS contract. `Scope.workspace` is a logical scope, not a filesystem directory or authenticated identity.

**Skills** hold reusable instructions with versioned metadata, content and digests. Reading a skill still permits only already-authorized tools. Loading instructions does not automatically execute their scripts or replace approval.

**Sandboxes** are explicitly selected execution capabilities. The existing Docker default requires a host-provided Linux Docker Engine and a local immutable image. It does not start Docker, pull images or inject credentials. Configure tool policies and resource limits using the [sandbox guide (Chinese)](repo:docs/sandbox.md).

These Alpha components are enabled within their experimental scope. Importing the SDK does not grant general system access.

## Replace the layer you need

Providers, tool sources, context, memory, retrievers, embeddings and executors have distinct extension contracts. Structural ports generally do not require framework inheritance. Implementations need stable identities, correct sync/async methods, completed return values and explicit cleanup.

Pure policies propose choices without network, model or storage I/O. Components needing asynchronous construction use existing entry points such as `abuild`. Directly injected resources follow owned/borrowed lifetime rules. See [extension contracts (Chinese)](repo:docs/extending.md) and [runtime and deployment](/en/docs/operations/).


## Extension return values and cleanup ownership

Custom control/event ports return finite JSON and completed typed states/receipts. Coroutines, locks, cycles and invalid states are rejected before copying. A rejected return value does not undo an accepted command: fix the adapter and retrieve its original receipt with the same ID/request. Native nested objects remain their producer's responsibility; the framework does not execute embedded coroutines.

`BuildContext.own()` refuses new resources after closing starts; the creator closes the rejected object. A custom CLI factory's synchronous close must actually finish and return None. Failure or a lazy result produces `validation_error`/exit code 2 even when the original Run was accepted or completed. Retain its request, Engine, lease and cleanup handle, then retry original cleanup and receipt recovery after fixing the component. Async clients use existing async assembly, not a synchronous close contract. See [extension contracts (Chinese)](repo:docs/extending.md) and [recovery](/en/docs/recovery/).

For a complete offline model/tool display example, see [runtime and deployment](/en/docs/operations/).
