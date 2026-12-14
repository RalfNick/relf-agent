---
title: Models & tools
description: Register ordinary Python functions, connect models through Agent or explicit LocalEngine assembly.
locale: en
slug: models-tools
sources: [docs/sdk-model-tools.md, docs/getting-started.md, docs/model-adapters.md, docs/completion-verification.md, README.md, docs/agent-api.md, docs/extending.md, docs/schema-validation.md, docs/managed-async-nodes.md, docs/vision-inputs.md]
---

## Start with the Agent entry

A single model/tool loop can start with `Agent` without assembling an Engine first. Save this offline example as `facade_agent.py` and run `python facade_agent.py` from a separate directory with the SDK installed:

```python
import asyncio
import json
from relf_agent import Agent, ModelResponse, ToolCall, ToolRegistry

tools = ToolRegistry()

@tools.tool(effect="read_only")
async def lookup(ticket: str):
    return {"ticket": ticket, "status": "open"}

class OfflineTicket:
    identity = {"kind": "website-agent-entry", "version": "1"}

    async def complete(self, messages, tools):
        if not any(message["role"] == "tool" for message in messages):
            return ModelResponse(tool_calls=(ToolCall("lookup", {"ticket": "INC-001"}, "one"),))
        return ModelResponse(output={"ticket": "INC-001", "status": "open"})

async def main():
    async with Agent(model=OfflineTicket(), tools=tools,
                     db_path=".ralf/facade.sqlite") as agent:
        run = await agent.submit("Check INC-001", command_id="facade-1", budget=8)
        observed = await run.wait(wait_timeout=10)
        print(json.dumps({"run_id": run.ref.run_id, "state": observed.snapshot.state,
                          "result": observed.snapshot.result}))

asyncio.run(main())
```

Expect `succeeded` and the ticket result. Repeating the script retrieves the same `run_id`. The deterministic Provider demonstrates the tool loop and recovery identity, not real model quality. Agent creates and owns this Runtime; the original Engine still controls tool dispatch and approvals.

For a real model, replace `OfflineTicket()` with an explicitly configured Provider, retain the `ToolRegistry`, and use new task identity and data. Nonempty `tools=[lookup]` lacks registered effect metadata and is rejected; type annotations do not imply authorization. `Agent.run(...)` combines submit/wait and returns `WaitResult`; inspect `snapshot.state`. Multiple Agents can share the existing Runtime with fixed database, component identities and resource ownership.

The following sections explain tool declarations and assembly when you need direct Engine control.

## Register a Python function

`ToolRegistry.tool` generates an argument schema from supported Python annotations. The function remains callable. Declare `effect` explicitly; annotation inference grants no authorization.

```python
from relf_agent import ToolRegistry

tools = ToolRegistry()

@tools.tool(effect="read_only", description="Read a ticket")
def lookup(ticket: str):
    return {"ticket": ticket, "status": "open"}
```

Complex types or constraints require an explicit schema or custom adapter. Defaults are validated and captured in registration identity. Register a new definition and use new-task configuration when that definition changes.

## What happens in a tool round trip

1. The agent declares allowed tool names; the provider receives descriptions and model context.
2. The model proposes a tool name and JSON arguments. The framework checks schemas, allowed scope, allowances and host authorization.
3. If approval is required, it records the original action and digest and pauses. After approval, the executor calls that tool.
4. The result becomes a receipt and enters subsequent model context. The model continues or returns final output.

A Python function remains directly callable; this execution evidence belongs to the framework-dispatched path. Registration neither exposes it to every agent nor places business code in an isolated environment.

## Connect a model and run

Set `OPENAI_API_KEY` and `RELF_MODEL` in the process environment. Choose a model actually available to your account. Save this complete example as `ticket_agent.py` in a new working directory. It uses a real provider and incurs provider usage; use the [offline application test](/en/docs/testing/) first if you want a key-free tool loop.

```python
import asyncio
import os
from relf_agent import (
    AgentSpec, LocalEngine, OpenAIChatProvider,
    SQLiteStore, ToolRegistry,
)

tools = ToolRegistry()

@tools.tool(effect="read_only", description="Read a ticket")
def lookup(ticket: str):
    return {"ticket": ticket, "status": "open"}

spec = AgentSpec(
    "assistant", "Read the ticket and summarize its status.",
    ("lookup",),
)

async def main():
    provider = OpenAIChatProvider(model=os.environ["RELF_MODEL"])
    with LocalEngine(
        SQLiteStore(".ralf/agent.sqlite"),
        providers={"default": provider}, tools=tools,
    ) as engine:
        run = engine.submit(spec, "Check INC-001",
                            command_id="request-001", budget=16)
        print(await engine.drive(run.run_id))

asyncio.run(main())
```

Run `python ticket_agent.py`. A successful response prints a snapshot with `state='succeeded'` and a ticket summary. Model behavior can differ; inspect failures using [approval and recovery](/en/docs/recovery/) and check the actual tool receipts rather than assuming the model called `lookup`. Repeating this exact command retrieves the original run; new input or configuration needs a new command ID.

Here `spec` is an `AgentSpec` declaration. The engine submits and drives it. The complete [Session example](/en/docs/sessions-memory/) instead creates an `Agent` entry that provides `open_session`; these are different objects.

The provider proposes responses and calls. The engine controls authorization and execution. Each compatible endpoint needs its own protocol and tool-call verification. See the [model adapter guide (Chinese)](repo:docs/model-adapters.md) for more adapters.

## Send images to a designated Agent

Enable `ModelCapabilities(images=True)` on the Provider. Create a `VisionInput` from the prompt and `ImagePart.from_bytes(...)`. Each request accepts up to four PNG, JPEG or WebP images, up to 256 KiB total after decoding. Use `GraphNode.include_images` to select who sees the images in a static graph. Image bytes are persisted with the request in the execution store or Temporal History. Apply the store's access and retention policy. To show an image in a later Turn, attach it to the new request or use an authorized Artifact reference. [Examples and adapter requirements (Chinese)](repo:docs/vision-inputs.md)

## Constrain final output

A tool argument schema constrains inputs. The agent's `output_schema` constrains its final result. Replace the preceding `spec` definition with:

```python
spec = AgentSpec(
    "assistant", "Read the ticket. Return ticket and status as JSON.",
    ("lookup",),
    output_schema={
        "type": "object",
        "properties": {
            "ticket": {"type": "string"},
            "status": {"type": "string"},
        },
        "required": ["ticket", "status"],
        "additionalProperties": False,
    },
)
```

Also change the submission to `command_id="request-structured-001"`, then run `python ticket_agent.py` again. The changed definition is a new request: reusing `request-001` with it raises `IdempotencyConflict`. Keep the database and original definition for recovering the old run. An already recorded response is not regenerated by rerunning a command.

Local validation and a provider's native structured output are separate layers. Configure native output explicitly where the adapter and model support it. Valid JSON does not prove the ticket was handled. Completion rules such as `ToolReceiptVerifier` check the current node's tool receipts. See [completion verification (Chinese)](repo:docs/completion-verification.md).

## Declare write boundaries

| Effect category | Intended use |
| --- | --- |
| `read_only` | Reading business information |
| `idempotent_write` | A downstream service honoring stable idempotency keys |
| `queryable_write` | An operation whose real result can be queried by its original effect identity |
| `unqueryable_write` | A write without automatic result lookup, requiring conservative treatment of unknown results |

A write tool can declare `requires_approval=True`. To receive host context, explicitly set `context_parameter`. The executor injects it; the model cannot supply it.

```python
@tools.tool(
    effect="idempotent_write",
    requires_approval=True,
    context_parameter="context",
    version="1",
)
def apply(value: int, *, context):
    return business_service.apply(
        value, idempotency_key=context.effect_key,
    )
```

Your application supplies `business_service`. The downstream system must actually honor its idempotency or query contract. Declaring an effect category does not create a cross-system exactly-once guarantee.

The model cannot supply `context.effect_key`. Timeouts, cancellation and exceptions do not establish that a business operation never ran. Retain the original action and recover or reconcile according to its effect category.

## Preserve identity and lifecycle

Keep credentials in the environment or trusted host. Changed identities of tools, providers, context or memory belong to new tasks; existing runs still need their original configuration. Python extensions are trusted host code. Configure isolation, permissions and shutdown explicitly in your deployment.

Use [integrations and extensions](/en/docs/integrations/) for existing MCP, HTTP or CLI tools. Read [approval and recovery](/en/docs/recovery/) to handle writes across timeouts and process exits.

Check signatures and return values in [API & CLI reference](/en/docs/api-reference/), verify an endpoint in [testing and evaluation](/en/docs/testing/), or continue one application through models, sessions and knowledge in the [application tutorial](/en/docs/app-tutorial/).

## Callable and schema maintenance boundaries

The fixed source strengthens pinning for functions, methods, partials, classes and identifiable `__call__` entry points. Opaque descriptors and shapes whose identity cannot be established are rejected early. Authors still explicitly version/configure closures, defaults, state, business clients and external dependencies. An entry-point fingerprint does not prove an arbitrary Python execution graph. Supported and rejected shapes are listed in the [extension guide (Chinese)](repo:docs/extending.md).

Ordinary function tools take object arguments; [managed async nodes](/en/docs/workflows/) accept complete JSON with separate config. Local schema wrapping preserves separate reference roots and declared embedded resources without fetching external files or URLs. Temporal retains its `#` reference subset. Reference-root fixes can change wrapper identity; recover original Runs with their original version. See [schema validation (Chinese)](repo:docs/schema-validation.md).
