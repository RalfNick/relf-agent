# Relf-Agent

[中文](https://github.com/RalfNick/relf-agent/blob/main/README.md) · English

Relf-Agent (Reliable and Extensible Lifecycle Framework for Intelligent Agents) is a Python framework for agents that call tools, pause for human approval, and resume durable execution. Start with a local agent and add multi-turn sessions, knowledge retrieval, workflows, and agent teams as the application grows.

When a ticket, an approval, or a file change outlasts one process, use the original task ID to inspect pending work and continue the run. Configure models, tools, storage, and execution backends through the SDK.

[Website](https://relfagent.com/en/) · [PyPI](https://pypi.org/project/relf-agent/) · [Docs](https://relfagent.com/en/docs/overview/) · [Examples](https://github.com/RalfNick/relf-agent/blob/main/examples/README.md)

## Quick start

Use Python 3.11–3.13. The commands below use Python 3.12. The offline ticket demo uses local SQLite and needs no model key or external service.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install relf-agent==0.1.0a21
relf --db demo.sqlite --format text demo --ticket INC-001
```

The demo proposes an operation and pauses in `waiting_approval`. Review the tool, arguments, and operation digest, then run the printed approval and resume commands. The task keeps the same Run ID and finishes in `succeeded`.

Run `relf init my-agent` to scaffold a standalone, editable application. Follow the [application tutorial](https://relfagent.com/en/docs/app-tutorial/) to add sessions, RAG, durable facts, and a workflow.

Install the SDK from PyPI and the companion document assistant from GitHub Releases. [Installation guide](https://relfagent.com/en/docs/installation/) · [Quick start](https://relfagent.com/en/docs/quickstart/) · [Release verification](docs/current-delivery.md)

## Build an agent with Python

The example below uses OpenAI Chat Completions and a read-only Python tool to look up a demo ticket. Set `OPENAI_API_KEY` and set `RELF_MODEL` to a model your account can use with function calling. Save it as `ticket_agent.py` and run `python ticket_agent.py`.

```python
import asyncio
import os

from relf_agent import Agent, OpenAIChatProvider, ToolRegistry

tools = ToolRegistry()


@tools.tool(effect="read_only", description="Look up a ticket's status")
def get_ticket(ticket_id: str) -> dict[str, str]:
    return {"ticket_id": ticket_id, "status": "open"}


async def main() -> None:
    async with Agent(
        name="ticket_assistant",
        instructions="Use get_ticket to look up the ticket before answering.",
        model=OpenAIChatProvider(model=os.environ["RELF_MODEL"]),
        tools=tools,
        db_path="tickets.sqlite",
    ) as agent:
        result = await agent.run("Check INC-001", command_id="check-inc-001")
        print(result.snapshot.state, result.snapshot.result)


asyncio.run(main())
```

Type annotations define the tool's argument schema, and `effect="read_only"` declares its effect. The `command_id` identifies the request. Submitting the same request with the same ID retrieves the original receipt.

## What you can build

| Use case | How to build it |
| --- | --- |
| **Ticket handling and internal operations** | Look up status, propose a change, call business APIs after approval, and continue after a process restart. [Approvals and recovery](https://relfagent.com/en/docs/recovery/) |
| **Internal document assistants** | Ingest documents, retrieve relevant passages with citations, and keep context for follow-up questions in a session. [Sessions, memory, and RAG](https://relfagent.com/en/docs/sessions-memory/) |
| **Multi-step business processes** | Use a graph for known steps, dependencies, and branches. Give extraction, review, and synthesis to separate agents, or use bounded planning when the path varies. [Workflows and teams](https://relfagent.com/en/docs/workflows/) |

## Capabilities

| Area | SDK components |
| --- | --- |
| **Models and outputs** | OpenAI Chat Completions and Responses, Anthropic, Gemini, and DeepSeek adapters. Text, structured output, function calling, and streaming depend on the protocol. [Models and tools](https://relfagent.com/en/docs/models-tools/) |
| **Tools and authorization** | Register Python functions or connect MCP, HTTP, and CLI tools. Declare each write's effect, approval requirements, and reconciliation capabilities. [Models and tools](https://relfagent.com/en/docs/models-tools/) |
| **Workflows and multi-agent teams** | Sequential workflows, static graphs, bounded parallelism, dynamic DAGs, and teams share the agent execution protocol. [Orchestration guide](https://relfagent.com/en/docs/workflows/) |
| **Context, memory, and knowledge** | Durable sessions, context compaction, long-term facts, document ingestion, and retrieval with citations. Use Redis or PostgreSQL for sessions and facts, and Qdrant for vector indexing. [Data and memory](https://relfagent.com/en/docs/sessions-memory/) |
| **Execution and observation** | The local engine uses SQLite by default. Use Temporal for supported workloads. Observe workflows and child runs through run events, cursors, and run trees. [Deployment and operations](https://relfagent.com/en/docs/operations/) |

## How approval and recovery work

1. **Propose an operation.** The model proposes a tool and its arguments. The execution engine checks the schema, authorization, and budget.
2. **Record the decision.** When approval is required, the framework saves the action and operation digest. Approval applies to that action with those arguments.
3. **Continue the original run.** Recovery uses persisted decisions and receipts. Reconcile an uncertain write against its original action. Deduplication of external writes depends on downstream idempotency keys or reconciliation APIs.

[API reference](https://relfagent.com/en/docs/api-reference/) · [Extension guide](https://relfagent.com/en/docs/integrations/) · [Contributing](https://github.com/RalfNick/relf-agent/blob/main/CONTRIBUTING.md) · [Apache-2.0](https://github.com/RalfNick/relf-agent/blob/main/LICENSE)
