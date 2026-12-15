---
title: 能力总览
description: 从业务目标选择 Agent、工具、记忆、知识与执行方式，逐步组合你的应用。
locale: zh
slug: overview
sources: [docs/basic-capabilities.md, docs/concepts.md, docs/support-journey.md, docs/agent-stream-updates.md, docs/agent-api.md, docs/managed-tools.md, docs/http-tools.md, docs/managed-async-nodes.md, docs/temporal-managed-nodes.md, docs/node-adapter-contracts.md, docs/local-documents-assistant.md, docs/current-delivery.md, docs/record-streams.md, docs/static-workflows.md, docs/vision-inputs.md, docs/session-api.md, docs/temporal-agent-api.md, docs/temporal-execution.md, docs/managed-memory.md, docs/extending.md]
---

## Relf-Agent 用来解决什么

Relf-Agent 是开源 Python Agent 框架。你定义模型、业务工具与任务结构，框架保存执行身份、模型响应、审批决定和工具回执，让任务能够被观察、控制，并在满足原配置与证据要求时恢复。

全称是 **Reliable and Extensible Lifecycle Framework for Intelligent Agents**，即**可靠、可扩展的智能体全生命周期框架**。定位是：**灵活构建智能体，可靠运行智能应用。** 模型推理、规划与成员协作提供智能能力，可替换组件支持业务定制，持久执行负责审批与恢复。

从 [PyPI 安装 SDK](/zh/docs/installation/) 即可完成离线工单。配套资料助手由 GitHub Release 单独提供，两者当前均为 **0.1.0a21 Alpha**。

一个典型工单流程是：读取工单 → 检索运维手册 → 提出变更 → 人工审批 → 执行工具 → 检查结果。可以先用一个 Agent 完成，再把固定步骤组合成 Workflow；需要成员协作时，再加入 Plan 或 Team。

先完成[离线快速开始](/zh/docs/quickstart/)。它使用 Python 3.11–3.13 与本地 SQLite，无需模型密钥、Redis、Temporal 或 Docker。

## 按任务选择能力

| 你的目标 | 使用的能力 | 从哪里开始 |
| --- | --- | --- |
| 让模型读取订单、处理工单或调用业务函数 | Provider、`AgentSpec`、`ToolRegistry`、参数与输出 Schema | [模型与工具](/zh/docs/models-tools/) |
| 关键写操作需要先确认，进程退出后还要继续 | Action、操作摘要、持久审批、业务回执与未知效果核验 | [审批与恢复](/zh/docs/recovery/) |
| 等待用户补充信息，随后继续原任务 | 持久问题、固定回复 Schema 与原 Run 续接 | [持久用户输入](/zh/docs/user-input/) |
| 同一用户连续对话，保留每轮任务和已知偏好 | Session / Turn、Facts、召回策略与 Context | [会话、记忆与 RAG](/zh/docs/sessions-memory/) |
| 根据手册或知识库回答，并保留来源 | 文档摄取、版本化 Knowledge、词法／向量／混合检索 | [会话、记忆与 RAG](/zh/docs/sessions-memory/) |
| 多个已知步骤依次或并行执行 | Workflow、静态依赖图、分支、输入映射与有界并行 | [工作流与多 Agent](/zh/docs/workflows/) |
| 在有限成员间规划、分工和检查结果 | Plan / Team、Planner、Verifier 与子 Run | [工作流与多 Agent](/zh/docs/workflows/) |
| 复用 MCP、HTTP 接口、固定 CLI 或文件资料 | ToolSource、Workspace、Skills 与显式策略 | [集成与扩展](/zh/docs/integrations/) |
| 用配置管理组件，按需接入独立 Worker | RuntimeProfile、版本化装配、Local／Temporal | [运行与部署](/zh/docs/operations/) |

## 从 a21 升级源码时要检查什么

以下变化在公开 a21 发布后合入。先[安装固定源码](/zh/docs/installation/#安装固定源码)，再按场景核对。

| 场景 | 需要检查的行为 |
| --- | --- |
| 打开历史 SQLite 数据库 | 首次可写打开会补建索引。提交下一轮前检查会话是否空闲。[会话与记忆](/zh/docs/sessions-memory/) |
| 接入自定义组件 | 由宿主提供 Scope，检查显式传入的策略和记忆字段。[运行配置](/zh/docs/operations/) |
| 操作 Temporal 中的任务 | 用原 RunRef 等待可处理的请求。已提交的审批可能先于查询结果到达。[控制与观察](/zh/docs/api-reference/) |
| 写入后 Worker 中断 | 按原操作标识核对业务结果，保留原回执。[恢复步骤](/zh/docs/recovery/) |

## 从示例开始构建应用

- **更轻的应用入口：** 从 `Agent(model=..., tools=...)` 开始，使用 AgentRun 等待、观察与控制；共享 Runtime 保留原资源归属。见[模型与工具](/zh/docs/models-tools/)。
- **连续应用开发：** 生成的 `agent_app.journey`／`customize` 连接 Session、RAG、Facts、Workflow 及组件替换。见[连续教程](/zh/docs/app-tutorial/)。
- **固定 HTTP 业务接口：** 为只读查询配置 GET 参数映射，为 JSON 写入固定 POST、PUT 或 PATCH。审批和效果核验由原策略控制。见[集成](/zh/docs/integrations/)。
- **分发一批任务或有限迭代：** 把列表展开为有界并行任务，按需汇总已采纳结果，或在明确轮数内逐轮检查结果。见[编排](/zh/docs/workflows/)。
- **完整 JSON 异步业务节点：** `GraphNode(executor=...)` 接收完整输入与独立配置；Local 及显式无会话 Temporal 子集复用原执行协议。见[工作流](/zh/docs/workflows/)。
- **有界观察与接入验证：** `subscribe_events`／`stream_updates` 使用原游标，展示策略可由 JSON／TOML 选择；`node-executor/core` 提供默认不执行的 N01–N10 检查。见[运行配置](/zh/docs/operations/)与[测试](/zh/docs/testing/)。
- **本地资料助手。** 在同一环境安装两个公开 a21 wheel。查询 Markdown／TXT 时可查看引用来源，批准后才保存新报告。见[配套应用](/zh/docs/app-tutorial/)。

公开制品的验收范围见[当前交付记录](current-delivery:docs/current-delivery.md)。部署前请验证自己的模型、外部服务和恢复场景。等待超时或展示结束需要与业务完成分别判断。

### a21 可用的新入口

| 要做的事 | 建议入口 |
| --- | --- |
| 提交前查看节点、条件和依赖，或按游标处理一批业务记录 | [工作流预览与记录流](/zh/docs/workflows/) |
| 在一个视图中跟踪父子 Run，找到需要人工处理的步骤 | [运行树观察](/zh/docs/operations/) |
| 由已结算的图检查点尝试另一条路径 | [审批与恢复](/zh/docs/recovery/) |
| 让指定 Agent 看图，或从 Excel 摄取可引用的数据行 | [图片输入](/zh/docs/models-tools/) · [会话、记忆与 RAG](/zh/docs/sessions-memory/) |

## 能力如何一起工作

```text
用户输入 + Agent / Workflow 定义
                 ↓
Session + Facts + Knowledge → Context → Provider
                                          ↓ 提出响应／工具调用
                               执行校验与持久化
                                          ↓
                              需要审批？→ 等待人工决定
                                          ↓
                              Tool → 回执／效果核验
                                          ↓
                              保存结果，完成原 Run
```

Provider 负责提出响应和工具调用，执行权威由 Engine 或 Temporal History 持有。检索结果、Skills 文本、模型提案都不能自行扩大工具权限。纯 Transform 和决策策略不执行外部 I/O，真实业务调用放在受管理工具中。

## 默认起点与可选组件

**本地基础路径：** 一个 Python 进程、一个本地执行数据库、普通 Python 工具。按需加入 Session、Facts、本地词法 RAG、顺序或静态工作流。先验证任务与恢复流程，再替换组件。

**显式选择的扩展：** 真实模型、语义 Embedding、远程数据后端、MCP／HTTP／CLI、Sandbox、Coding 委托与 Temporal 分别有配置、资源和支持子集要求。当前 Alpha 中，远程及服务化等扩展按各自指南作为实验性能力使用；默认教程不依赖它们。当前支持和验收范围以[实现清单](repo:docs/implementation-status.md)为准。

有模型适配器，不表示所有线上型号兼容；有检索器，不表示语义质量已满足业务要求；一次 Local 成功，也不代表任意 Temporal 组合已验证。execution credits 是执行额度，不是货币、Token 或供应商费用硬上限。

## 三条学习路径

### 业务工具助手

[快速开始](/zh/docs/quickstart/) → [模型与工具](/zh/docs/models-tools/) → [审批与恢复](/zh/docs/recovery/)。先接只读查询，再为写工具配置正确的效果类别、幂等／核验契约和审批。

### 知识与多轮对话

[核心概念](/zh/docs/concepts/) → [会话、记忆与 RAG](/zh/docs/sessions-memory/) → [集成与扩展](/zh/docs/integrations/)。先区分会话历史、长期事实和知识文档，再选择来源、召回和上下文策略。

### 多步骤业务流程

[工作流与多 Agent](/zh/docs/workflows/) → [运行与部署](/zh/docs/operations/) → [审批与恢复](/zh/docs/recovery/)。固定步骤优先用静态图，需要规划时再明确允许成员、次数、并发与预算。

通过站内[连续应用教程](/zh/docs/app-tutorial/)，在同一个工单应用中加入模型、Session、RAG、Facts 和 Workflow。方法签名查 [API 与 CLI 参考](/zh/docs/api-reference/)，离线回归、模型兼容与真实质量边界见[测试与评估](/zh/docs/testing/)。
