# AgentScope SDK 与 RELF 的审批和业务回执恢复对照

本批复用订单发布评测的固定操作、同一套 SQLite 业务台账和相同进程退出点。
三种配置分别使用 RELF 受管理节点、AgentScope 原生审批后重放、
AgentScope 原生审批后先查业务回执。台账按操作 ID 幂等接收写入，同时记录
全部写请求和查询，以区分请求重发与实际业务变更。
[复现入口](../../docs/recovery-comparison.md#agentscope-sdk-的同场景对照)

RELF 通过原 Action 持久保存审批并在恢复时核验原业务效果。AgentScope SDK
通过原生审批事件和 `AgentState` 继续执行，评测应用保存原审批事件、已接纳
的审批命令和最终答复。两种 AgentScope 方案共用这份应用状态，先查回执的
方案在每次进入写工具时查询业务台账。
[AgentScope 2.0 人工审批说明](https://agentscope.io/blog/agentscope-faq/#q11-can-a-person-approve-tool-calls-or-interrupt-an-agent)

## 结果

三种配置分别对批准、拒绝、提交后进程退出各重复三次，共 **27/27 通过**。
独立读取了 27 份 SQLite 台账和 153 份进程结果，核对错误摘要、正常拒绝、
原审批恢复和重复命令。进程在业务提交后退出时，每次用例的实际计数如下。

| 配置 | 写请求 | 回执查询 | 实际业务变更 |
| --- | ---: | ---: | ---: |
| RELF 原 Action 恢复 | 1 | 1 | 1 |
| AgentScope 应用重放 | 2 | 0 | 1 |
| AgentScope 应用先查回执 | 1 | 2 | 1 |

正常批准三种配置均写一次，AgentScope 查询配置在写入前查一次回执。
拒绝与错误摘要阶段均为零业务调用。
[机器可读结果](../../evals/results/relf-agentscope-recovery-20261203.json)

## 环境与证据范围

- 两端使用同一台本机的 Python 3.11.14 和 SQLite 3.50.4。AgentScope 代码来自干净的
  `48c4b9ce0f9a3f86e5c3385d43cd2220245eef10`，运行时报告
  `2.0.10dev`。原可编辑环境的安装元数据记录为 `2.0.8`，
  按实际代码和提交识别本次结果。
- RELF 使用隔离安装的 `0.1.0a8+nodesessiondiag.133`。其 wheel
  SHA-256 为 `bbd43c0262f69240b4d4bddfa28310889f411231811c29a83d4a41e12cf63807`。
  核对了源码、wheel 与安装目录的 580 个产品文件。两组原统一候选
  和 .133 原制品通过原摘要校验。
- 原 LangGraph 默认对照在其既有 Python 3.12.7 隔离环境重验 **9/9 项通过**。
  可选适配器初次缺少 CLI 选项的失败、首轮 3 项 AgentScope 回放及之后的
  独立正式结果均保留。
- 机器可读报告 SHA-256 为
  `643593bc80cc43513cb30cc977920fcb9689511843cbc6dcabfd0ad83cbf51a7`。
  独立台账、进程结果及核验脚本保存在 `dist/framework-agentscope-recovery/`。

验证范围为单业务、单本机、串行操作与固定响应。AgentScope Service 的托管
状态、跨宿主运行、真实模型任务效果和独立采用继续另行验收。
