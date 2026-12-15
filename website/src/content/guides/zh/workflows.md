---
title: 工作流与多 Agent
description: 从静态图到有界的 Plan 与 Team，按任务需要选择编排方式。
locale: zh
slug: workflows
sources: [docs/static-workflows.md, docs/orchestration.md, docs/parallel-workflows.md, docs/dynamic-dag.md, docs/concepts.md, docs/user-input.md, docs/managed-tools.md, docs/runtime-assembly.md, docs/managed-async-nodes.md, docs/temporal-managed-nodes.md, docs/schema-validation.md, docs/fan-out-workflows.md, docs/bounded-loop-workflows.md, docs/record-streams.md]
---

## 先选择任务结构

| 结构 | 适合的任务 |
| --- | --- |
| 单 `AgentSpec` | 一个模型与工具循环 |
| `WorkflowSpec` / 静态图 | 已知步骤、依赖、分支与输入映射 |
| `TeamSpec` | 注册成员之间的顺序、路由或监督协作 |
| `DynamicWorkflowSpec` | 在明确成员与次数上限内规划、执行、验证与重规划 |

先从最小结构开始。子 Run 继续遵循原有工具、审批、预算与效果恢复协议。

## 提交前预览工作流

在新目录生成静态图示例，先检查拓扑，再运行任务：

```bash
relf init preview-graph --template graph
cd preview-graph
relf --config runtime.toml --format text preview --spec graph.json
relf preview --spec graph.json --mermaid > graph.mmd
```

文本输出应包含 `triage` 及带条件的 `urgent`／`routine`，Mermaid 文件可用于查看依赖。可继续运行 `python -m agent_app --input urgent --command-id previewed-task`，检查结果是否走紧急分支。预览读取声明，不提交 Run、不连接模型。提供 `--config` 可预检默认 Profile 声明，运行时仍负责凭据和实际组件装配。

本地 SQLite 动态 DAG 已采纳计划后，可用 `relf --db PATH preview --run RUN_ID --compare 0` 比较当前计划与修订 0。进度和审批状态仍由原 Run 提供。见[静态图预览](repo:docs/static-workflows.md#提交前预览编排)与[已采纳计划](repo:docs/dynamic-dag.md#查看已采纳的计划版本)。

## 运行一个静态图

安装 SDK 后，选择一个不存在的目录：

```bash
relf init my-graph --template graph
cd my-graph
python -m agent_app --input urgent --command-id urgent-task
```

`graph.json` 定义依赖、分支和结果映射，`runtime.toml` 定义 Provider 与版本。模板使用离线回显；它验证执行与装配链路，不代表模型任务质量。

保存提交、稍后继续的方式：

```bash
python -m agent_app --input urgent --command-id queued-task --submit-only
relf --config runtime.toml resume RUN_ID
relf --config runtime.toml --format text inspect RUN_ID
```

静态图支持显式依赖、条件、输入映射和合并；有界并行需要显式配置 `max_concurrency`。纯 Transform 只做 JSON 数据计算，外部 I/O 使用受管理工具。完整定义见[静态图指南](repo:docs/static-workflows.md)。

## 不需要模型时，直接运行 async Tool 流程

a21 SDK 的 graph 模板还生成一个独立的订单／库存工具应用。从一个可写工作目录开始，选择不存在的目标：

```bash
relf --format text init ../my-tool-flow --template graph
cd ../my-tool-flow
python -m agent_app.tool_graph --order-id ORD-1 --command-id order-1
python -m agent_app.tool_graph --order-id ORD-1 --command-id order-1
```

两次应得到相同 `run_id` 和结果；`model_actions=0`、`tool_actions=2`、`credits_spent=2`。`lookup → stock` 是两个只读 async Python 工具，结果包含订单、SKU 和可用性。新订单使用新命令 ID；这不是实际网络调用或写入效果证明。

先仅提交另一个订单：

```bash
python -m agent_app.tool_graph --order-id ORD-2 --command-id order-2 --submit-only
```

将 `RUN_ID` 换成上条返回的实际 ID，再检查、恢复并确认 `succeeded`：

```bash
relf --db .ralf/tool-graph.sqlite --factory agent_app.tool_runtime:create_engine --format text inspect RUN_ID
relf --db .ralf/tool-graph.sqlite --factory agent_app.tool_runtime:create_engine resume RUN_ID
relf --db .ralf/tool-graph.sqlite --format text inspect RUN_ID
```

`tool-runtime.toml` 显式声明 `providers = {}`，`tool-graph.json` 定义节点和映射，`agent_app/tool_runtime.py` 注册 `order-fixture` 及原恢复工厂。替换其中两个 async 函数即可接自己的业务；同步注册工厂只装配工具，异步客户端按[异步装配](repo:docs/async-assembly.md)管理，不能返回未等待的 coroutine。

上述普通 Tool／Transform 流程使用有限 Local 图，`providers={}` 仍须显式填写。普通 Agent／混合图需要可解析的 Provider；下方另列 Temporal 无模型 executor 节点的显式注册条件。Tool 节点复用原 Action、预算、授权、审批、回执和未知效果核验；不是任意节点／reducer 或逐记录数据流。

### 给新工具流程加审批

从上面的 `my-tool-flow` 目录执行。只在新项目首次提交前改配置，不改写旧 Run 的 Profile：

```bash
relf --format text init ../approved-tool-flow --template graph
cd ../approved-tool-flow
python -c 'from pathlib import Path; p=Path("tool-runtime.toml"); p.write_text(p.read_text().replace("requires_approval = false", "requires_approval = true"))'
python -m agent_app.tool_graph --order-id ORD-3 --command-id order-3
```

首次停在 `waiting_approval`：已创建第一个 Tool Action（`tool_actions=1`），但尚未派发，`credits_spent=0`。这里的 Action 数不等于实际 handler 调用数。用返回的 Run ID 检查提案，从 pending 取 `ACTION_ID`／`OPERATION_DIGEST`，为每项决定选择自己的稳定 `DECISION_ID`：

```bash
relf --db .ralf/tool-graph.sqlite --factory agent_app.tool_runtime:create_engine --format text inspect RUN_ID
relf --db .ralf/tool-graph.sqlite --factory agent_app.tool_runtime:create_engine approve RUN_ID ACTION_ID --digest OPERATION_DIGEST --command-id DECISION_ID
relf --db .ralf/tool-graph.sqlite --factory agent_app.tool_runtime:create_engine resume RUN_ID
relf --db .ralf/tool-graph.sqlite --format text inspect RUN_ID
```

第一个节点批准后，resume 可能停在第二个节点审批；重新检查新的 Action／digest，换一个决定 ID，再执行上述控制步骤，直到 Snapshot 为 `succeeded`。重试同一批准使用原 ID，只回读原回执，不增加调用；最终仍为两个 Tool Action、0 个 Model Action、2 credits。此例对只读工具演示审批；改成写操作时另行声明真实效果类别、下游幂等／查询与核验契约。

## 使用受管理异步组件节点

已有异步业务组件、完整数组输入或独立配置时，可以使用 `GraphNode(executor="receipt", config={...})`，不必包装成模型 Agent。组件提供非空、有限 JSON 对象 `identity` 和真正的 `async execute(input, config, context)`；`NodeExecutorRegistry.register(NodeExecutorSpec(..., effect="..."), component)` 显式注册。`input` 是完整有限 JSON，`config` 是独立对象；同步函数返回 coroutine 不满足端口。组件无需继承框架类。`effect="queryable_write"` 还必须实现真正异步的 `reconcile(input, config, context)`；其他效果类别可选。

进入[固定源码](/zh/docs/installation/#安装固定源码)的仓库根目录，保持虚拟环境激活，选择不存在的 `../managed-node-app`：

```bash
mkdir ../managed-node-app
git show 074b4ade19dc907d5b108e0c8e872b4e50fdc71d:examples/managed_async_nodes.py > ../managed-node-app/managed_async_nodes.py
cd ../managed-node-app
python managed_async_nodes.py --db .ralf/receipts.sqlite --command-id receipt-1 --pause-before-approval
python managed_async_nodes.py --db .ralf/receipts.sqlite --command-id receipt-1
python managed_async_nodes.py --db .ralf/receipts.sqlite --command-id receipt-1
```

该脚本仅写两个本地示例 SQLite 库，不调用模型或实际库存服务。第一条执行命令停在 `waiting_approval`，实际业务请求为 0；第二条重新打开原库、批准原 Action 并完成，`requests_total=effects_total=1`、`spent=2`；第三条回读相同 Run／Action／effect key，`requests_this_process=0`、`receipt_replay_matches=true`。示例自动批准仅用于已知本地夹具；真实应用应先审查原工具、完整参数和操作摘要。

执行库是 `.ralf/receipts.sqlite`，独立业务回执在相邻的 `.ralf/receipts.sqlite.business.sqlite`；两者均保留。示例按实际 effect key 和相同参数去重，这是业务实现的保证。新操作使用新 command ID，原操作保留原代码、配置、路径与 ID。

### 通过 Profile 使用默认 identity 节点

默认 `identity` adapter 只复制输入，config 只能为空。另选一个已安装 SDK 的可写应用目录，将下列代码保存为 `copy_node.py`，执行两次 `python copy_node.py`：

```python
import asyncio
import json
from relf_agent import GraphNode, GraphWorkflowSpec, RuntimeBuilder, RuntimeProfile, ValueRef

profile = RuntimeProfile(
    "nodes", "1", {},
    {"workflow_executors": {"adapter": "identity", "config": {}}},
)
flow = GraphWorkflowSpec(
    "copy", [GraphNode("copy", executor="identity")], output=ValueRef("copy")
)
with RuntimeBuilder().build(profile, ".ralf/identity-nodes.sqlite") as runtime:
    handle = runtime.submit(flow, [1, None, "hello"], command_id="copy-1", budget=2)
    snapshot = asyncio.run(runtime.drive(handle.run_id))
    print(json.dumps({"run_id": handle.run_id, "state": snapshot.state, "result": snapshot.result}))
```

两次均应为 `succeeded`、结果 `[1, null, "hello"]` 且 Run ID 相同。JSON／TOML 使用同一 `components.workflow_executors` 声明；完整配置与自定义同步／异步工厂见[节点装配指南](repo:docs/managed-async-nodes.md)。注册表借用组件；工厂通过原 `BuildContext.own/own_async` 登记资源，退出前等待实际执行结束再关闭客户端。

Local 在建立运行时时固定节点注册表的入口。替换原注册表方法后，重新提交或恢复会按定义漂移处理。为新实现使用新版本，并为旧 Run 保留原注册表。

### Local 与 Temporal 的节点边界

| 节点或组合 | Local | Temporal |
| --- | --- | --- |
| 普通 Tool／纯 Transform 节点 | 已支持的有限图 | 本次未支持 |
| `GraphNode(executor=...)` | 串行、有界并行及原嵌套图 | 显式启用的无会话串行／有界并行、Agent 混合图和原 Team／Dynamic 嵌套 |
| executor 图结合 Session／Turn／native session history | 按 Local 原支持组合 | 拒绝；Coding composition、部署准入和该图的 parent completion policy 也不支持 |

Temporal 的 SDK 入口为 `TemporalRuntime(providers={}, tools=ToolRegistry(), workflow_executors=nodes)`，或使用 `TemporalProfile` 的同名组件；显式注册节点时可配置 `providers={}`，混合图中的 Agent 仍需 Provider。需要先安装 Temporal extra、准备 Service／Worker、原发布和队列；[无模型 Service 示例](repo:docs/temporal-managed-nodes.md)提供完整命令，本页离线流程不启动服务。发布检查全部注册节点：只要注册表包含任一非 `read_only` 节点，即使当前图未选中它，也必须提供耐久 `EffectJournal`；纯只读注册集合不要求 Journal。

节点复用原 Action、审批、预算、结果与效果核验。`input_schema`／`config_schema` 在派发前验收；注册和 GraphNode 两级输出 Schema 在真实回执与结算保存后验收。失败不能撤销实际效果或授权重写。Local 保持独立 Schema 引用根，Temporal 限于原 `#` 引用子集。静态图仍要求无环。有限分发和迭代通过下方的规划策略实现。

新的默认 `NodeCapacityOwner` 仍有 16 个执行槽。槽满且原调用尚未取得执行权时，Temporal History 可以记录 `node_capacity_waiting` 并安排有界等待，继续使用同一 Action、attempt、effect key 和预算。等待同时受原 Activity 窗口及 64 次容量拒绝上限约束，耗尽时报告 `node_capacity_timeout`。旧发布、显式旧 owner 及已取得执行权后的未知结果仍按原契约处理。图的 `max_concurrency` 只限制图内调度。见[容量与恢复](repo:docs/temporal-managed-nodes.md)和[接入检查](/zh/docs/testing/)。

## 分发一批任务，或按结果迭代

- `FanOutDAGPlanner(worker="worker", reducer=None, items_path=(), max_items=32)` 将非空列表展开成初始 DAG。每项用 `map-0000` 等稳定键标识，对应输入下标。可选汇总成员在所有 Worker 结果被采纳后，接收这些键到结果的映射。配置汇总时将它计入 `max_steps`；并发、每个子 Run 的预算及审批仍由原定义控制。超量输入会被拒绝。
- `BoundedLoopPolicy(worker="worker", max_iterations=3)` 同时注册为 Planner 和 PlanVerifier，定义选择 `planner="bounded-loop"` 与 `verifier="bounded-loop"`，并使用 `plan_mode="dag"`。每轮 Worker 接收 `task`、`previous`（首轮为 null）和从 1 开始的 `iteration`。默认检查采纳结果中的 `done == true`。达到上限还没满足条件时，核验失败并给出 `loop_iteration_limit`。如允许 N 轮，至少为原定义保留 N 个步骤和 N 个修订，以及足够预算。只选择 Planner 会让默认 Verifier 在首轮完成。

在[固定源码](/zh/docs/installation/#安装固定源码)根目录运行下列命令，选择不存在的目标目录并保持虚拟环境激活。两个示例仅使用 Local SQLite 和只读算术。脚本仅对本地夹具内的已知操作自动批准。
```bash
mkdir ../bounded-workflow-app
git show 074b4ade19dc907d5b108e0c8e872b4e50fdc71d:examples/fan_out_workflow.py > ../bounded-workflow-app/fan_out_workflow.py
git show 074b4ade19dc907d5b108e0c8e872b4e50fdc71d:examples/bounded_loop_workflow.py > ../bounded-workflow-app/bounded_loop_workflow.py
cd ../bounded-workflow-app
python fan_out_workflow.py --db .ralf/batch.sqlite --command-id batch-1 --pause-before-approval
python fan_out_workflow.py --db .ralf/batch.sqlite --command-id batch-1
python fan_out_workflow.py --db .ralf/batch.sqlite --command-id batch-1
python bounded_loop_workflow.py --db .ralf/loop.sqlite --command-id loop-1 --pause-second-approval
python bounded_loop_workflow.py --db .ralf/loop.sqlite --command-id loop-1
python bounded_loop_workflow.py --db .ralf/loop.sqlite --command-id loop-1
```

分发示例首次停在审批，调用数为 0。第二次沿同一 Run 完成，汇总为 `{"keys":["map-0000","map-0001","map-0002"],"values":[9,1,4],"total":14}`，调用数、回执数和消耗均为 4。迭代示例在第二轮审批停下时已有 1 次调用；恢复后第三轮完成，结果中的 `value=3`、`done=true`，调用数、回执数和消耗均为 3。两者第三次运行回读原 Run，`receipt_replay_matches=true`、`requests_this_process=0`。保留执行库和相邻的 `.business.sqlite` 回执库。

需要 JSON／TOML 装配时，按[分发与汇总](repo:docs/fan-out-workflows.md)和[有限迭代](repo:docs/bounded-loop-workflows.md)显式选择工厂。Temporal 复用原父子执行与 History，需独立配置 Service／Worker，并遵守选定节点组合的限制。

## 按游标处理业务记录

`RecordStreamPolicy` 将分页来源、只读 Operator 和结果 Sink 组织为有界 Workflow。上一页的 Sink 回执结算后才推进游标，审批或未知写效果会阻止继续派发。适用于有限批处理、订单同步或索引更新。跨根 Run 续接时，由业务系统以来源和记录 ID 去重。启用 Temporal 时按实际的 Sink、EffectJournal 和 Worker 组合验收。[配置、离线示例与恢复](repo:docs/record-streams.md)

## 定义一个团队

下面的例子用离线 Provider 理解成员委派，无需模型密钥：

```python
import asyncio
from relf_agent import AgentSpec, RuntimeBuilder, RuntimeProfile, TeamSpec

profile = RuntimeProfile(
    "team", "1", {"default": {"adapter": "offline-echo"}},
)
team = TeamSpec(
    "review-team",
    {
        "research": AgentSpec("research", "Research"),
        "review": AgentSpec("review", "Review"),
    },
    child_budget=4,
)
with RuntimeBuilder().build(profile, ".ralf/team.sqlite") as runtime:
    handle = runtime.submit(team, "task", command_id="first", budget=8)
    print(asyncio.run(runtime.drive(handle.run_id)))
```

Team 的默认策略包括 `sequential`、`router` 与 `supervisor`。每个成员可以选择自己的模型、工具与输出约束；父级保留委派身份与子 Run 链接。

## 动态规划也需要边界

Plan 通过已注册的 Planner 与 Verifier 提出有限步骤。配置允许成员、`max_revisions`、`max_steps`、`max_concurrency` 与子预算。规划只是提案，执行事实仍由引擎提交。

并非每种后端都支持所有嵌套组合。支持范围与配置细节见[编排指南](repo:docs/orchestration.md)。

## 把业务步骤放在合适的节点

以工单为例，先读取信息和检索手册，再诊断；只有满足变更条件才进入写工具，最后检查回执并汇总答复。已知依赖与条件可直接表达为静态图，不必每次重新规划流程。

| 节点职责 | 选择 | 执行要点 |
| --- | --- | --- |
| 解释输入、使用工具、生成结论 | Agent 节点 | 模型、允许工具、输出和预算按定义固定 |
| 明确调用外部业务能力 | Tool 节点 | 保存 Action、审批与回执，不额外制造模型调用 |
| 字段投影、JSON 合并等计算 | Transform 节点 | 同步纯计算，不隐藏网络或数据库 I/O |

这些是 Local 图的节点选择；Temporal 不支持所有相同节点和组合。节点输出通过显式映射交给后继，不能只依赖模型聊天中提到的结果。

## 理解团队策略与计划修订

| 策略 | 如何协作 | 常见用途 |
| --- | --- | --- |
| `sequential` | 按成员顺序传递任务及已保存结果 | 研究后复核、诊断后整理答复 |
| `router` | 根据配置路由字段选择注册成员 | 按业务类型分派专家 |
| `supervisor` | 有限并行 worker 后由指定 supervisor 汇总 | 收集独立分析，再形成结论 |

路由、角色、并发和预算都显式配置。成员名称不授予额外工具权限，成员同意也不会自动批准其他成员的写操作。

需要 DAG 或嵌套成员时，使用对应定义及已支持子集。计划修订创建新的逻辑调用，不改写原已完成结果、效果或批准。业务未完成时由显式 Verifier 提出后续步骤，并继续受次数与预算限制。

## 并行、预算与人工暂停

`max_concurrency` 限制并发委派，父预算约束整个任务，子预算在委派时预留。等待恢复、效果未知或实际调用未停止的孩子，仍可能占用容量和额度，不能换 ID 绕过。

父子 Run 分别可观察。孩子需要审批时，先检查实际子 Run 的 pending、原 Action 与摘要，处理原批准或核验，再推进父任务。取消父任务不证明下游业务已回滚。

只并行独立分支；依赖前一步结果的任务通过图边表达次序。细节见[有界并行](repo:docs/parallel-workflows.md)。

## 恢复与部署

恢复消费原计划、委派身份与已保存结果。对实际子 Run 审批或核验后，再驱动原父 Run。取消停止后续派发，不自动回滚业务效果。

Local 使用原本地执行存储。Temporal 使用独立的 Worker、发布与执行配置，以原 Workflow History 为权威；本地成功不代表分布式组合已经验证。准备部署时阅读[Temporal 执行指南](repo:docs/temporal-execution.md)及当前支持矩阵。

子任务等待用户输入时，从 `root.pending()` 定位问题实际所属 RunRef 并向它回复，见[持久输入](/zh/docs/user-input/)。默认 wait 可能在根仍为 `running` 时报告 `control_available`，应根据 pending 证据选择控制。完整顺序应用见[连续应用教程](/zh/docs/app-tutorial/)，修改后按[测试与评估](/zh/docs/testing/)验证。
