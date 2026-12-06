# Relf-Agent

中文 · [English](https://github.com/RalfNick/relf-agent/blob/main/README.en.md)

Relf-Agent（Reliable and Extensible Lifecycle Framework for Intelligent Agents）是一个 Python 智能体框架。它持久化模型响应、审批和工具回执，让任务能在进程重启后继续。

[官网](https://relfagent.com/zh/) · [PyPI](https://pypi.org/project/relf-agent/) · [文档](https://relfagent.com/zh/docs/overview/) · [示例](https://github.com/RalfNick/relf-agent/blob/main/examples/README.md)

## 核心能力

- **Agent 与 Workflow**。构建单智能体、顺序和图工作流，组合动态计划与多智能体团队。
- **审批与恢复**。把审批绑定到具体工具操作，使用已保存的回执恢复任务，并核验结果不明的写操作。
- **模型、工具与数据扩展**。替换模型适配器，接入 Python 或 MCP 工具，按需配置会话、上下文、长期记忆和 RAG。
- **执行后端**。使用 Local 和 SQLite 开始开发，按工作负载和支持范围接入 Temporal。

## 快速开始

使用 Python 3.11–3.13。这个离线示例使用本地 SQLite，无需模型密钥或外部服务。

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install relf-agent==0.1.0a21
relf --db demo.sqlite --format text demo --ticket INC-001
```

任务会停在 `waiting_approval`。检查待批工具和参数，按输出的命令批准并恢复任务，直到状态为 `succeeded`。

Python 导入名为 `relf_agent`，CLI 为 `relf`。要生成可编辑的项目，运行 `relf init my-agent`，然后按[快速开始指南](https://relfagent.com/zh/docs/quickstart/)接入自己的模型和工具。

## 文档

- [模型与工具](https://relfagent.com/zh/docs/models-tools/)
- [工作流与多智能体](https://relfagent.com/zh/docs/workflows/)
- [审批与恢复](https://relfagent.com/zh/docs/recovery/)
- [会话、记忆与 RAG](https://relfagent.com/zh/docs/sessions-memory/)
- [部署与集成](https://relfagent.com/zh/docs/integrations/)

欢迎提交问题和改进。参见[贡献指南](https://github.com/RalfNick/relf-agent/blob/main/CONTRIBUTING.md)。项目采用 [Apache-2.0](https://github.com/RalfNick/relf-agent/blob/main/LICENSE) 许可证。
