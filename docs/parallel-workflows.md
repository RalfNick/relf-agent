# 有界并行 Workflow

版本：0.1.0.dev12；日期：2026-10-06。静态图可以显式开启单个 Run 内的并发，Agent、受管理 Tool 和纯 Transform 节点共用原有审批、预算、取消与效果恢复协议。默认继续串行。依赖、条件和绑定见[静态图指南](static-workflows.md)。

## 开箱即用

```sh
relf init my-parallel --template parallel
cd my-parallel
python -m agent_app --input task --command-id first
python -m agent_app --input queued --command-id second --submit-only
relf --config runtime.toml resume RUN_ID
relf --config runtime.toml --format text inspect RUN_ID
```

用提交返回的 ID 替换 `RUN_ID`。模板有两个独立 Agent 和一个显式合并节点，离线 Provider 立即回显。它验证执行链路；真实异步模型、HTTP/MCP 工具或同步工具线程可以重叠等待外部调用。模板不证明模型任务质量，也不是性能 benchmark。

## 定义并行图

```python
import asyncio
from relf_agent import (
    AgentSpec,
    GraphNode,
    GraphWorkflowSpec,
    InputMap,
    RuntimeBuilder,
    RuntimeProfile,
    ValueRef,
)

flow = GraphWorkflowSpec(
    "report",
    [
        GraphNode("research", agent=AgentSpec("research", "Research the task.")),
        GraphNode("verify", agent=AgentSpec("verify", "Verify the task.")),
        GraphNode(
            "join",
            transform="identity",
            depends_on=("research", "verify"),
            input=InputMap({"research": ValueRef("research"), "verify": ValueRef("verify")}),
        ),
    ],
    max_concurrency=2,
    output=ValueRef("join"),
)
profile = RuntimeProfile("parallel", "1", {"default": {"adapter": "offline-echo"}})
with RuntimeBuilder().build(profile, ".ralf/parallel.sqlite") as engine:
    handle = engine.submit(flow, "task", command_id="report-001")
    print(asyncio.run(engine.drive(handle.run_id)))
```

`max_concurrency` 是 1..32 的整数。1 不进入声明或计划，保留原串行请求身份；2..32 使用计划 v3。JSON／TOML graph 声明也支持此字段。它限制一个 Run 同时活动的节点，不能限制多个 Run 的总量、租户配额或模型费用。纯 Transform 是同步计算，不会提供 CPU 并行；需要 I/O 时使用 Tool。

同一个 Provider、ToolExecutor、工具或记忆适配器可能被多个节点并发调用。适配器应支持并发使用，或者在自身实现中串行化必要的资源。自定义后台线程仍由应用负责；框架追踪它通过受管理接口启动的真实工具／核验／记忆线程和 MCP worker。

## 首次成功与成功数门槛

在静态并行图的汇合节点上声明 `min_successes`。达到指定数量的已确认成功后，下游可以立即运行。`ValueRef("$join")` 读取已选前置节点的 ID／结果映射。以下配置收到一个可靠来源后即可汇总：

```python
from relf_agent import AgentSpec, GraphNode, GraphWorkflowSpec, ValueRef

flow = GraphWorkflowSpec(
    "catalog-lookup",
    [
        GraphNode("primary", agent=AgentSpec("primary", "Look up the primary record.")),
        GraphNode("backup", agent=AgentSpec("backup", "Look up the backup record.")),
        GraphNode(
            "summary",
            agent=AgentSpec("summary", "Summarize the confirmed result."),
            depends_on=("primary", "backup"),
            min_successes=1,
            input=ValueRef("$join"),
        ),
    ],
    max_concurrency=2,
    output=ValueRef("summary"),
)
```

`min_successes` 从 1 到前置节点数。设置 1 即采用最先被父 Run 确认的成功结果。开启门槛的图使用静态计划 v5，需要 `max_concurrency >= 2`。分支来源必须为只读能力。原顺序、并行和共享状态计划继续使用各自历史格式。

Local 和 Temporal 在派发下游时固定已选节点及输入。较晚完成的分支不会替换已选结果。使用 [GraphState](static-workflows.md#共享状态与字段合并) 时，汇合后沿该依赖路径读取的状态也按原选择固定。最终全图状态仍汇总各成功写入节点。

已确认的模型失败、结果校验失败或成员完成拒绝可以使只读来源不可用。达到门槛已无可能时，Run 失败。已启动的其他分支继续保有原审批、预算和恢复责任。发布根结果前仍等待这些分支收尾，未确认的执行继续保留原有核验状态。

## 按已确认失败走备用节点

使用 `on_failure_of` 将备用节点绑定到一个直接依赖。只有该依赖记录了已确认
失败，且其余依赖满足原规则，备用节点才会准备执行。下面的流程按主节点结果
选择正常答复或备用来源。备用节点同时收到原始请求和结构化失败信息。

```python
from relf_agent import AgentSpec, GraphNode, GraphWorkflowSpec, InputMap, ValueRef

flow = GraphWorkflowSpec(
    "catalog-with-fallback",
    [
        GraphNode("primary", agent=AgentSpec("primary", "Read the primary catalog.")),
        GraphNode(
            "answer",
            agent=AgentSpec("answer", "Summarize the primary result."),
            depends_on=("primary",),
            input=ValueRef("primary"),
        ),
        GraphNode(
            "fallback",
            agent=AgentSpec("fallback", "Try an alternate catalog and explain the result."),
            depends_on=("primary",),
            on_failure_of="primary",
            input=InputMap({"task": ValueRef(), "failure": ValueRef("$failure")}),
        ),
    ],
)
```

`$failure` 仅在声明了 `on_failure_of` 的节点中可用。其值包含 `node_id` 和
`code`，可用 `BranchCondition(ValueRef("$failure", ("code",)), "validation_error")`
筛选。候选错误码包括 `provider_error`、`validation_error` 和
`completion_rejected`。源节点的工具须为只读，备用节点按自己的工具授权、
审批和效果分类执行。执行结果未知、等待审批、取消等状态仍沿原执行流程推进。
同一失败至少要有一条匹配的备用路径成功完成，图才可确认成功。

子 Agent 完成后，图节点仍会校验自己的 `output_schema`。已结算的只读分支
若违反该 Schema，Local 和 Temporal 都将它记为 `validation_error`。
已声明的备用分支可通过 `$failure` 接管；在成功数门槛中，只统计校验通过的节点。
原子 Run 的结果保留在原始记录里，用于授权诊断。[验收记录](../architecture/reviews/2026-12-02-routed-node-output.md)

Local 和 Temporal 使用静态计划 v6 编码此声明，并支持并发上限 1。成功数门槛
仍可用于图中的其他节点。恢复使用原节点结果、审批和证据。[动态 DAG](dynamic-dag.md#动态-dag-的失败分支)也支持在规划提案中声明失败路径。[LangGraph 节点故障处理](https://docs.langchain.com/oss/python/langgraph/fault-tolerance#error-handling)

## 对已确认的写入执行补偿

在备用节点声明 `compensates`，指定需要补偿的直接写入依赖。另一个直接依赖
用 `on_failure_of` 指定已确认的只读失败来源。以下流程在库存预留完成、后续核验
失败时，进入独立的释放审批。

```python
from relf_agent import AgentSpec, GraphNode, GraphWorkflowSpec, InputMap, ValueRef

flow = GraphWorkflowSpec(
    "release-reservation-on-validation-failure",
    [
        GraphNode("reserve", executor="reserve_inventory"),
        GraphNode(
            "verify",
            agent=AgentSpec("verify", "Validate the reservation."),
            depends_on=("reserve",),
            input=ValueRef("reserve"),
        ),
        GraphNode(
            "release",
            executor="release_inventory",
            depends_on=("reserve", "verify"),
            on_failure_of="verify",
            compensates="reserve",
            input=InputMap({"original": ValueRef("$effect")}),
        ),
    ],
)
```

在 `NodeExecutorRegistry` 中注册实际写入与补偿实现，补偿执行器需设置
`requires_approval=True`。Local 也可使用已登记的直接 Tool 节点。
补偿输入必须包含一个完整的 `ValueRef("$effect")`。该值由引擎从已采纳的
Tool Action 得出，包含 `run_id`、`node_id`、`action_id`、`effect_key` 和
`result`，随补偿参数进入原审批摘要。业务实现可用原效果键、记录版本或回执中的
业务 ID 做核对。补偿本身有独立的 Action、额度和效果键。

如果原写入响应丢失，先沿原 Action 核验原写入。确认结算后，图继续判断失败路径。
补偿拒绝时，原写入回执仍可用于人工处理。多个补偿的顺序由图中的依赖声明。
工作流结果可使用补偿回执表达业务状态，例如 `compensated`。

此入口覆盖 Local 与支持受管理节点的 Temporal 静态图。Temporal 写入使用
原 EffectJournal。部署和恢复时，Worker 需使用支持该声明的代码与原组件版本。
[动态 DAG](dynamic-dag.md#动态-dag-的写入补偿)可用同一效果绑定组合单写入成员。

## 上下文、审批与恢复

每个节点保存自己的已绑定输入、消息、决策计数、接收证据和结果。Agent 的会话 ID 为 `<parent-session>:node:<node-id>`，提交时一并预留；父 Run 已失败／取消但仍有工作未退出时也保留预留。父会话不隐式加入分支历史；不同分支通过 `ValueRef`／`InputMap` 分享结果。长期事实仍按 Agent 名称作用域召回；相同 Agent 名称可以看到相同事实。诊断显示节点输入、状态、结果、会话 ID 和错误，不公开内部执行帧。

所有分支属于同一个 Run、信用预算、命令日志和事件序列。一个分支等待审批或效果核验时，它的后继等待，其他独立就绪分支可以继续。活动分支全部暂停后，父状态优先报告 `waiting_reconciliation`，其次 `waiting_approval`。检查所有节点和待审批操作，逐项审批后恢复原 Run；重复命令返回原回执。

恢复时每个未完成帧每次 drive 至多尝试一次，防止一个未知操作忙循环。审批或人工核验在另一个分支等待期间受理后，可能需要再次 `drive`／`resume` 继续刚刚退出的帧；父状态此时可为 `running`，不代表已有后台服务自动推进。

失败停止新节点，等待已经启动的调用结束并保存效果证据。已完成节点结果保留；取消也停止后续调度，不会撤销业务写入。调用者取消 drive 时，监督任务继续追踪已启动工作；只要节点 Task 或真实受管理线程仍活跃，不能释放 Coordinator 或重启同一 Run。整个事件循环取消后，同步线程仍可能运行，需等待真实线程退出再关闭。`workflow.quiescent=false` 表示资源仍未确认静止；`wait_for_threads()`、正常执行收尾或关闭会在真实工作退出后清理标记。进程崩溃留下的终态标记，由原 Run 的 `drive`／`resume` 在持有新 Coordinator 并采纳残留证据后清理。

恢复复用已落盘的模型响应和工具观察；尚未接收落盘的模型调用可能重试并留下未知信用预留。外部写是否可重试仍由效果分类决定：下游幂等键、核验接口或人工确认不可省略。未知写即使 Run 已失败／取消也保留。框架不承诺任意外部操作恰好执行一次。

## 扩展调度策略

`WorkflowScheduler` 是纯同步端口，带非空 JSON `identity`，实现 `select(plan, input, states, limit) -> WorkflowBatch`。默认 `StaticWorkflowScheduler` 按声明顺序选择就绪节点。状态为脱离存储的 JSON 副本，不含内部帧；limit 是当前剩余槽位。自定义策略可选择就绪节点的顺序及非空子集，不能改输入绑定、跳过集合、依赖或完成语义，也不能超过槽位。

```python
from relf_agent import StaticWorkflowScheduler, WorkflowBatch


class ReverseReady(StaticWorkflowScheduler):
    identity = {"kind": "reverse-ready", "version": "1"}

    def select(self, plan, input, states, limit):
        batch = super().select(plan, input, states, limit)
        return WorkflowBatch(
            tuple(reversed(batch.selections)), batch.skipped, batch.done, batch.result
        )


# LocalEngine(..., workflow_scheduler=ReverseReady())
# registry.register("workflow_scheduler", "reverse", lambda config, context: ReverseReady())
```

版本化 Profile 的 `components.workflow_scheduler` 默认 adapter 为 `static-ready`，接受空配置。调度身份仅进入 v3 图 Manifest；旧 Agent、sequence、v1/v2 图的默认身份保持不变。单节点帧内部固定使用默认串行编译器／解释器处理已接受节点；父级调度器是并行选择权威。执行恢复不会重新编译原图。

v3 图需要 dev12 及原版本组件，dev11 无法继续。SQLite Schema 仍为 v1；ExecutionStore 实现需在 `session_owner` 中识别 Run 的可选 `session_ids` 预留列表，以及终态 Run 的 `workflow.quiescent=false` 保留标记，并保持原有事务、事件、预算和独占租约契约。当前没有多进程执行池、分布式调度、ChildRun、Planner、团队消息或数据流引擎。
