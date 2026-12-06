# Relf-Agent

[中文](https://github.com/RalfNick/relf-agent/blob/main/README.md) · English

Relf-Agent (Reliable and Extensible Lifecycle Framework for Intelligent Agents) is a Python framework for building agents. It persists model responses, approvals, and tool receipts so tasks can continue after a process restarts.

[Website](https://relfagent.com/en/) · [PyPI](https://pypi.org/project/relf-agent/) · [Docs](https://relfagent.com/en/docs/overview/) · [Examples](https://github.com/RalfNick/relf-agent/blob/main/examples/README.md)

## Capabilities

- **Agents and workflows.** Build single agents, sequential workflows, and graphs, and compose dynamic plans and multi-agent teams.
- **Approvals and recovery.** Bind approval to a specific tool action, resume tasks using saved receipts, and reconcile writes with unknown outcomes.
- **Extensible models, tools, and data.** Swap model adapters, connect Python or MCP tools, and configure sessions, context, long-term memory, and RAG.
- **Execution backends.** Start with the local engine and SQLite, and adopt Temporal for supported workloads.

## Quick start

Use Python 3.11–3.13. This offline demo uses local SQLite and needs no model key or external service.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install relf-agent==0.1.0a21
relf --db demo.sqlite --format text demo --ticket INC-001
```

The task pauses in `waiting_approval`. Review the proposed tool and arguments, then run the printed approval and resume commands until the task reaches `succeeded`.

Import the SDK as `relf_agent` and use `relf` on the command line. Run `relf init my-agent` to scaffold an editable project, then follow the [quickstart guide](https://relfagent.com/en/docs/quickstart/) to add your own model and tools.

## Documentation

- [Models and tools](https://relfagent.com/en/docs/models-tools/)
- [Workflows and multi-agent teams](https://relfagent.com/en/docs/workflows/)
- [Approvals and recovery](https://relfagent.com/en/docs/recovery/)
- [Sessions, memory, and RAG](https://relfagent.com/en/docs/sessions-memory/)
- [Deployment and integrations](https://relfagent.com/en/docs/integrations/)

Issues and improvements are welcome. See the [contributing guide](https://github.com/RalfNick/relf-agent/blob/main/CONTRIBUTING.md). The project is licensed under [Apache-2.0](https://github.com/RalfNick/relf-agent/blob/main/LICENSE).
