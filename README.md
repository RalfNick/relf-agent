# Relf-Agent

当前公开版本为 `0.1.0a21` Alpha。SDK 与资料助手可从 [GitHub Release](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a21) 配套安装，摘要与验收见[当前交付](https://github.com/RalfNick/relf-agent/blob/main/docs/current-delivery.md)。

用 [Workflow 预览](https://github.com/RalfNick/relf-agent/blob/main/docs/static-workflows.md#提交前预览编排)先核对节点和依赖，用[运行树](https://github.com/RalfNick/relf-agent/blob/main/docs/agent-stream-updates.md#观察运行树)跟踪子任务和待处理操作。已结算的任务可从[保留的检查点](https://github.com/RalfNick/relf-agent/blob/main/docs/static-workflows.md#在-local-和-temporal-从检查点启动独立-run)开启分支。批量处理和知识接入见[记录流](https://github.com/RalfNick/relf-agent/blob/main/docs/record-streams.md)、[表格摄取](https://github.com/RalfNick/relf-agent/blob/main/docs/document-ingestion.md#摄取并引用-excel-工作表行)与[图片输入](https://github.com/RalfNick/relf-agent/blob/main/docs/vision-inputs.md)。

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](https://github.com/RalfNick/relf-agent/blob/main/LICENSE)

**灵活构建智能体，可靠运行智能应用。**

**Reliable and Extensible Lifecycle Framework for Intelligent Agents** — 可靠、可扩展的智能体全生命周期框架。

Relf-Agent 把模型决策、工具调用、人工审批和业务结果保存为明确的执行步骤，让 Agent 任务在进程重启后继续。模型、工具、上下文、记忆和检索组件可以独立替换，从本地 SQLite 的单 Agent 逐步组合到 Workflow、Plan／Team 与 Temporal 执行。

原项目名为 Ralf-Agent，仓库现为 [RalfNick/relf-agent](https://github.com/RalfNick/relf-agent)。从 `0.1.0a6` 起发行名、Python 导入与命令统一为 `relf-agent`、`relf_agent`、`relf`；a5已改发行名，但仍使用旧导入和旧命令。历史 a2／a3／a4 使用 `ralf-agent`，原制品及恢复标识保持不变。详见[名称与兼容边界](https://github.com/RalfNick/relf-agent/blob/main/docs/project-naming.md)。

[官网](https://relfagent.com/) · [快速开始](#快速开始) · [文档目录](https://github.com/RalfNick/relf-agent/blob/main/docs/README.md) · [示例](https://github.com/RalfNick/relf-agent/blob/main/examples/README.md) · [贡献指南](https://github.com/RalfNick/relf-agent/blob/main/CONTRIBUTING.md) · [更新记录](https://github.com/RalfNick/relf-agent/blob/main/CHANGELOG.md)

> 本地基础应用可使用离线示例，无需模型密钥、Redis、Temporal 或 Docker。发行名为 `relf-agent`，Python 导入为 `relf_agent`，CLI 为 `relf`。

> 默认分支为 `main`。公开制品、历史 Alpha 和官网固定源码教程的安装方式见[安装指南](https://github.com/RalfNick/relf-agent/blob/main/docs/installation.md)。

## 为什么使用 Relf-Agent

- **审批后再执行：** 写工具声明效果类别和审批要求，批准绑定到具体操作与参数。
- **保留任务进度：** 已保存的模型响应、工具回执和命令身份用于恢复原 Run，避免从头重跑整个任务。
- **处理未知效果：** 写操作结果不明时暂停核验，保留原 Action 和业务证据。
- **按需组合组件：** Python 工具、模型 Provider、Session、Facts、知识库与上下文都有显式替换入口。
- **从单 Agent 到编排：** 顺序工作流、静态图、有界并行、动态规划和团队复用执行协议。

## 快速开始

使用 Python 3.11–3.13，在独立环境安装 a21 SDK 并运行离线示例。

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install 'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/relf_agent-0.1.0a21-py3-none-any.whl#sha256=b460d984ac5e46822de023f11a5a4ebc2f102f892e86d9c1800ebb253d86141b'
python -m pip check
relf --version
relf --db .ralf/demo.sqlite --format text demo --ticket INC-001
```

版本应显示 `Relf-Agent 0.1.0a21`。如需资料助手，请在同一环境安装配套 wheel，命令见[当前交付入口](https://github.com/RalfNick/relf-agent/blob/main/docs/current-delivery.md)。框架源码开发者可在 checkout 中使用 `python -m pip install -e .`，并核对实际提交。

Demo 使用离线脚本 Provider 和本地测试业务，停在 `waiting_approval`。检查输出中的工具与参数，执行输出给出的批准命令，再执行恢复命令；完成后状态为 `succeeded`。可随时查看原任务：

```bash
relf --db .ralf/demo.sqlite --format text inspect RUN_ID
relf --db .ralf/demo.sqlite --format text resume RUN_ID
relf --db .ralf/demo.sqlite status RUN_ID
```

将 `RUN_ID` 替换为实际值。`--db`、`--factory`、`--format` 是全局参数，放在子命令前；默认输出 JSON。审批回执表示决定已保存，任务结果通过 `resume`／`status` 获取。

创建可编辑的独立工程：

```bash
relf --format text init ../my-agent
cd ../my-agent
python -m agent_app --ticket INC-001
relf --factory agent_app.runtime:create_engine --format text inspect RUN_ID
```

生成的 `agent_app/runtime.py` 包含 Provider、Python 工具、业务回执和恢复工厂。检查操作后按 `inspect` 输出审批与恢复；自定义工程使用自己的原工厂。完整步骤见[首用教程](https://github.com/RalfNick/relf-agent/blob/main/docs/getting-started.md)，wheel 与可选依赖见[安装指南](https://github.com/RalfNick/relf-agent/blob/main/docs/installation.md)。

## 编写自己的 Agent

下面的例子使用真实模型和一个只读 Python 工具。先通过环境变量设置 `OPENAI_API_KEY` 与 `RALF_MODEL`，然后保存为 `my_agent.py` 并运行 `python my_agent.py`。调用会产生对应供应商用量。

```python
import asyncio
import os

from relf_agent import (
    AgentSpec,
    LocalEngine,
    OpenAIChatProvider,
    SQLiteStore,
    ToolRegistry,
)

tools = ToolRegistry()


@tools.tool(effect="read_only", description="Read a test ticket")
def lookup(ticket: str):
    return {"ticket": ticket, "status": "open"}


provider = OpenAIChatProvider(model=os.environ["RALF_MODEL"])
spec = AgentSpec("assistant", "Read the ticket and summarize its status.", ("lookup",))


async def main():
    with LocalEngine(
        SQLiteStore(".ralf/my-agent.sqlite"), providers={"default": provider}, tools=tools
    ) as engine:
        run = engine.submit(spec, "Check INC-001", command_id="request-001", budget=16)
        print(await engine.drive(run.run_id))


asyncio.run(main())
```

函数类型注解生成输入 Schema。写工具还需声明效果类别、审批及幂等／核验方式，详见[模型与工具 SDK](https://github.com/RalfNick/relf-agent/blob/main/docs/sdk-model-tools.md)。相同 `command_id` 与相同请求找回原回执；请求内容变化时为新任务使用新 ID。模型协议与配置见[模型接入指南](https://github.com/RalfNick/relf-agent/blob/main/docs/model-adapters.md)。

## 按任务选择入口

| 你想做什么 | 从这里开始 |
| --- | --- |
| 理解 Run、Action、Session 和恢复 | [核心概念](https://github.com/RalfNick/relf-agent/blob/main/docs/concepts.md)、[恢复指南](https://github.com/RalfNick/relf-agent/blob/main/docs/recovery-guide.md) |
| 在同一应用中逐步加入能力 | [连续工单教程](https://github.com/RalfNick/relf-agent/blob/main/docs/support-journey.md) |
| 接入模型与自己的工具 | [SDK 指南](https://github.com/RalfNick/relf-agent/blob/main/docs/sdk-model-tools.md)、[模型适配](https://github.com/RalfNick/relf-agent/blob/main/docs/model-adapters.md)、[MCP 工具](https://github.com/RalfNick/relf-agent/blob/main/docs/managed-tools.md) |
| 配置多轮会话、记忆与知识问答 | [Session](https://github.com/RalfNick/relf-agent/blob/main/docs/session-api.md)、[记忆与 RAG](https://github.com/RalfNick/relf-agent/blob/main/docs/recall-and-rag.md)、[推荐 Harness](https://github.com/RalfNick/relf-agent/blob/main/docs/recommended-harness.md) |
| 组合工作流与多个 Agent | [静态图](https://github.com/RalfNick/relf-agent/blob/main/docs/static-workflows.md)、[并行工作流](https://github.com/RalfNick/relf-agent/blob/main/docs/parallel-workflows.md)、[Plan／Team](https://github.com/RalfNick/relf-agent/blob/main/docs/orchestration.md) |
| 用 JSON／TOML 配置与替换组件 | [运行装配](https://github.com/RalfNick/relf-agent/blob/main/docs/runtime-assembly.md)、[扩展指南](https://github.com/RalfNick/relf-agent/blob/main/docs/extending.md) |
| 使用 Workspace、Skills 或沙箱 | [Workspace](https://github.com/RalfNick/relf-agent/blob/main/docs/workspace.md)、[Skills](https://github.com/RalfNick/relf-agent/blob/main/docs/skills.md)、[Sandbox](https://github.com/RalfNick/relf-agent/blob/main/docs/sandbox.md) |
| 接入 Temporal、服务或 Coding 执行 | [完整文档目录](https://github.com/RalfNick/relf-agent/blob/main/docs/README.md#部署服务与-coding)及各指南的支持边界 |
| 查 SDK、CLI 与支持范围 | [API 参考](https://github.com/RalfNick/relf-agent/blob/main/docs/api-reference.md)、[实现清单](https://github.com/RalfNick/relf-agent/blob/main/docs/implementation-status.md) |

## 执行与恢复保证

Local 使用持久执行记录，Temporal 使用原 History 作为各自执行权威。恢复继续使用原定义、配置身份和已采纳证据；已保存响应不重新询问模型，已保存工具观察用于推进结果。

工具声明 `read_only`、`idempotent_write`、`queryable_write` 或 `unqueryable_write`。未知写效果可能停在 `waiting_reconciliation`，需要核验后继续；框架不承诺外部系统 exactly-once。取消停止后续调度，不撤销已发出的业务操作。预算单位是整数 execution credits，不是金额或供应商 Token 硬限额。

Python 工具与配置工厂属于可信宿主代码。沙箱与服务身份需要显式配置；安全及部署边界见[安全说明](https://github.com/RalfNick/relf-agent/blob/main/SECURITY.md)，排障见[恢复指南](https://github.com/RalfNick/relf-agent/blob/main/docs/recovery-guide.md)。

## 参与贡献

欢迎提交问题复现、文档改进、示例和修复。开发环境、测试要求及 PR 说明见[贡献指南](https://github.com/RalfNick/relf-agent/blob/main/CONTRIBUTING.md)；文档分类与维护约定见[文档维护指南](https://github.com/RalfNick/relf-agent/blob/main/docs/documentation-guide.md)。

[架构设计](https://github.com/RalfNick/relf-agent/blob/main/architecture/design.md) · [剩余能力与路线](https://github.com/RalfNick/relf-agent/blob/main/docs/remaining-work.md) · [发布流程](https://github.com/RalfNick/relf-agent/blob/main/docs/releasing.md) · [历史记录入口](https://github.com/RalfNick/relf-agent/blob/main/docs/project-history.md)

## 开源协议

Relf-Agent 采用 [Apache License 2.0](https://github.com/RalfNick/relf-agent/blob/main/LICENSE)，第三方归属信息见 [NOTICE](https://github.com/RalfNick/relf-agent/blob/main/NOTICE)。再分发与修改请遵循许可证要求；外部模型服务、模型权重和第三方依赖适用各自的许可或服务条款。贡献许可见 [CONTRIBUTING.md](https://github.com/RalfNick/relf-agent/blob/main/CONTRIBUTING.md#license)。

## 历史公开 a2

原a2继续保留旧导入`ralf_agent`和旧命令`ralf`，使用独立环境与其原教程，不运行上面的a6入口示例。原下载地址与SHA保持：

```bash
python -m pip install 'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a2/ralf_agent-0.1.0a2-py3-none-any.whl#sha256=dfac0e38b2a879d8eb0c23dd5889774a0d64860c9ffe1945f9ef945629f95a46'
```
