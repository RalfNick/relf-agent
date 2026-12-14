# Relf-Agent

中文 · [English](https://github.com/RalfNick/relf-agent/blob/main/README.en.md)

Relf-Agent（Reliable and Extensible Lifecycle Framework for Intelligent Agents）是一个面向工具调用、人工审批和可恢复执行的 Python 智能体框架。你可以从一个本地 Agent 开始，逐步加入多轮会话、知识检索、Workflow 和多智能体协作。

当工单、审批或文件变更需要跨进程继续时，可以用原任务 ID 查看状态和待办，再推进原任务。模型、工具、存储和执行后端都通过 SDK 接口配置。

[官网](https://relfagent.com/zh/) · [PyPI](https://pypi.org/project/relf-agent/) · [文档](https://relfagent.com/zh/docs/overview/) · [示例](https://github.com/RalfNick/relf-agent/blob/main/examples/README.md)

## 快速开始

使用 Python 3.11–3.13。以下命令以 Python 3.12 为例。离线工单示例只需要本地 SQLite，无需模型密钥或外部服务。

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install relf-agent==0.1.0a21
relf --db demo.sqlite --format text demo --ticket INC-001
```

示例会生成一个操作提案，并停在 `waiting_approval`。检查输出中的工具、参数和操作摘要，执行输出给出的批准命令，再执行恢复命令。任务继续使用同一个 Run ID，完成后显示 `succeeded`。

运行 `relf init my-agent` 可生成一个独立、可编辑的应用。按[上手教程](https://relfagent.com/zh/docs/app-tutorial/)逐步加入会话、RAG、长期事实和 Workflow。

SDK 从正式 PyPI 安装。配套资料助手通过 GitHub Release 提供。[安装指南](https://github.com/RalfNick/relf-agent/blob/main/docs/installation.md) · [快速开始](https://github.com/RalfNick/relf-agent/blob/main/docs/getting-started.md) · [当前交付](https://github.com/RalfNick/relf-agent/blob/main/docs/current-delivery.md)

## 用 Python 构建自己的 Agent

下面的 Agent 用 OpenAI Chat Completions 和一个只读 Python 工具查询演示工单。设置 `OPENAI_API_KEY` 和 `RELF_MODEL`，其中模型名应为你的账号可用且支持函数调用的型号。保存为 `ticket_agent.py` 后运行 `python ticket_agent.py`。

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

工具的类型注解用于生成参数 Schema，`effect="read_only"` 声明该操作只读。`command_id` 标识本次请求，以同一个 ID 和相同请求重提会找回原回执。

## 可以构建什么

| 场景 | 可以组合的能力 |
| --- | --- |
| **工单处理与内部运维** | 查询状态、拟定处理方案、审批后调用业务 API，并在进程重启后继续。[审批与恢复](https://relfagent.com/zh/docs/recovery/) |
| **内部资料助手** | 摄取资料、检索相关段落并返回来源引用，用 Session 保留后续问答的上下文。[会话、记忆与 RAG](https://relfagent.com/zh/docs/sessions-memory/) |
| **多步骤业务流程** | 用图表达固定步骤、依赖和分支，让不同 Agent 负责提取、核对和汇总。任务路径可变时，使用有边界的动态计划。[Workflow 与团队](https://relfagent.com/zh/docs/workflows/) |
| **本地代码工作台** | 在浏览器中执行仓库任务、审阅变更、创建 Draft PR 和跟踪 CI。[Relf Workspace 启动与配置](https://github.com/RalfNick/relf-agent/blob/main/apps/web/README.md) |

## 核心能力

| 能力 | SDK 提供的入口 |
| --- | --- |
| **模型与输出** | OpenAI Chat Completions／Responses、Anthropic、Gemini、DeepSeek 适配器。按协议使用文本、结构化输出、函数调用和流式输出。[模型与工具](https://relfagent.com/zh/docs/models-tools/) |
| **工具与授权** | 注册 Python 函数，接入 MCP、HTTP 和 CLI 工具。为写操作声明效果类别、审批要求和核验能力。[模型与工具](https://relfagent.com/zh/docs/models-tools/) |
| **Workflow 与多智能体** | 顺序流程、静态图、有界并行、动态 DAG 和 Team，沿用 Agent 的工具、审批与恢复协议。[编排指南](https://relfagent.com/zh/docs/workflows/) |
| **上下文、记忆与知识** | 持久会话、上下文压缩、长期事实、文档摄取和带来源的检索。会话和事实可接入 Redis 或 PostgreSQL，向量索引可接入 Qdrant。[数据与记忆](https://relfagent.com/zh/docs/sessions-memory/) |
| **执行与观察** | Local 默认使用 SQLite。支持的工作负载可使用 Temporal。通过 Run 事件、游标和运行树观察流程及子任务。[部署与运维](https://relfagent.com/zh/docs/operations/) |

## 审批和恢复如何工作

1. **提出操作。** 模型提出工具和参数，执行引擎校验 Schema、授权和预算。
2. **记录决定。** 需要批准时，框架保存具体 Action 和操作摘要。审批绑定到这次操作及其参数。
3. **继续原任务。** 恢复时使用已持久化的决策和回执。写操作结果不明时，用原 Action 核验。外部写入的去重依赖下游的幂等键或核验接口。

[API 参考](https://relfagent.com/zh/docs/api-reference/) · [扩展指南](https://github.com/RalfNick/relf-agent/blob/main/docs/extending.md) · [贡献指南](https://github.com/RalfNick/relf-agent/blob/main/CONTRIBUTING.md) · [Apache-2.0](https://github.com/RalfNick/relf-agent/blob/main/LICENSE)
