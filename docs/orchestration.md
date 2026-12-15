# 动态规划与多 Agent

## 当前组合入口：2026-11-10

开发源码 `3965925` 的 Team／Dynamic 成员已可组合原 Agent、顺序 Workflow、Graph、Team 和 Dynamic，支持有限嵌套、动态 DAG 及原 pending-node patch，详见[动态 DAG](dynamic-dag.md)。默认接入另有[有限列表分发／汇总](fan-out-workflows.md)与[有界执行／检查](bounded-loop-workflows.md)。Local／Temporal 保持各自原执行权威和明确的组合限制，不把一种后端的支持自动授予另一种。

下文 dev14 的“成员限定 AgentSpec”“不是动态 DAG”等表述只描述原批次，后面的 dev15／dev17 追加及上述指南说明后续范围；历史正文与成绩保留。当前快照见[交付入口](current-delivery.md)。有界迭代必须同时选择 Planner／Verifier，不能据此放开静态环检查、重复 Team 成员、共享 reducer 或逐记录流式 Workflow。

`TeamSpec`／`DynamicWorkflowSpec`可以显式设置 `completion_policy="name"`。原父权威冻结业务子Run和回执，再采纳纯gate及可选受管理模型验证；模型验证不能放宽gate或替换候选结果。Plan反馈进入下一次实际规划，Team仅accept/reject。接口、默认参考链路、配置与恢复边界见[业务完成验证](parent-completion.md)。未选中政策的旧定义保持。

dev14 的 TeamSpec 和 DynamicWorkflowSpec 使用受管理父子 Run。各成员仍是 AgentSpec，使用同一 Harness、模型、工具、上下文、记忆、审批及效果恢复。父级保存委派与 PlanRevision；策略只提出方案，LocalEngine 提交执行事实。

## 从安装包开始

```shell
relf --format text init my-team --template team
cd my-team
python -m agent_app --input hello --command-id first
```

`--template plan` 创建规则规划项目。两个模板都包含可编辑 workflow.json/runtime.toml，默认离线 Echo；支持 --submit-only、--resume 和命令重放。它们证明运行链路，不能作为真实 AI 能力评分。

```python
import asyncio

from relf_agent import AgentSpec, RuntimeBuilder, RuntimeProfile, TeamSpec


profile = RuntimeProfile("team", "1", {"default": {"adapter": "offline-echo"}})
team = TeamSpec(
    "review-team",
    {"research": AgentSpec("research", "Research"), "review": AgentSpec("review", "Review")},
    child_budget=4,
)
with RuntimeBuilder().build(profile, ".ralf/team.sqlite") as runtime:
    handle = runtime.submit(team, "task", command_id="first", budget=8)
    print(asyncio.run(runtime.drive(handle.run_id)))
```

成员可分别配置国内外 Provider、工具、Schema 和版本；异步记忆/RAG 组合通过 abuild 创建同一个 LocalEngine。JSON/TOML load_spec 支持 team/dynamic，并保留显式 member_order。

## 三种默认团队策略

| strategy | 调度与输入 | 汇总 |
| --- | --- | --- |
| sequential | 按成员顺序执行；输入为 task + 已保存 results | 最后成员结果 |
| router | strategy_config.routes 根据 task 中 route_field 选择注册成员 | 选中成员结果 |
| supervisor | 有限并行 workers；其输入为原任务，supervisor 输入为 task + worker results | supervisor 结果 |

Supervisor 由 strategy_config.supervisor 显式命名；Router 的路由必须命中注册成员，无默认越权 fallback。默认策略的 max_concurrency 为 1–64，每个成员最多委派一次。成员可声明 Agent 或受支持的嵌套编排。

TeamStrategy 是纯同步 `select(TeamRequest) -> TeamSelection`，identity 必须版本化。TeamSelection 提出 ChildCall 或最终 JSON，不执行业务工具。自定义策略通过 LocalEngine(team_strategies={"custom": strategy})，或 ComponentRegistry 工厂返回同名映射；SDK 不要求继承 SequentialTeam。

根 Team 可通过 `TeamSpec.image_members` 指定接收原图的直接成员。见[带图任务与 Temporal 配置](vision-inputs.md#在-team-中指定读图成员)。

使用 `TeamSpec(input_schema=...)` 校验调用方交给 Team 的任务。成员接收的
输入仍由所选 TeamStrategy 构造，成员 Workflow 的 Schema 会在接纳该成员时
校验其实际输入。[Workflow 输入 Schema](static-workflows.md#声明-workflow-输入-schema)

## 按顺序轮转审阅

`RoundRobinTeam` 按 `TeamSpec` 声明的成员顺序轮转，最后一位之后回到第一位。适合起草、审阅、修订这类有限轮次协作。每轮独立创建受管理子 Run，成员收到 `{"task": 原任务, "turns": 最近已确认结果}`，其中每条结果带原调用 `id`、`member` 和 `result`。默认在 `max_steps` 结束，返回最后一轮结果。为成员配置 `finish_members` 后，该成员使用 `RoundRobinTeam.output_schema()` 返回 `{"kind":"continue","result":...}` 或 `{"kind":"finish","result":...}`，后者可提前结束。其他成员的同形输出仍按业务数据传递。

```python
from relf_agent import AgentSpec, RoundRobinTeam, TeamSpec

team = TeamSpec(
    "draft-review",
    {
        "writer": AgentSpec("writer", "根据近期审阅意见起草或修订。"),
        "reviewer": AgentSpec(
            "reviewer",
            "核对最新稿件。需要修订时返回 continue 和意见，通过时返回 finish 和结果。",
            output_schema=RoundRobinTeam.output_schema(),
        ),
    },
    strategy="round-robin",
    strategy_config={"finish_members": ["reviewer"]},
    max_steps=6,
    turn_history=4,
    child_budget=4,
)
```

SDK 宿主通过 `team_strategies={"round-robin": RoundRobinTeam()}` 登记。Local 和 Temporal Profile 可声明以下组件。

```toml
[profiles.components.team_strategies]
adapter = "round-robin"
```

离线试用时，先按上文创建 Team starter，再将 `workflow.json` 的 `strategy` 改成 `round-robin`、`strategy_config` 改为 `{}`，设置 `max_steps` 为 `4`、`turn_history` 为 `2` 和 `max_concurrency` 为 `1`，然后把上面的 TOML 加到 `runtime.toml`。运行原 `python -m agent_app` 命令可观察四轮执行。重复原命令可读取同一 Run 的结果。

`turn_history` 取 1–32，要求固定 `max_steps`，在 Local 和 Temporal 均按原派发顺序从子 Run 回执构建最近结果。结果窗口最多 32 KiB 的 UTF-8 JSON，达到上限先舍弃较早记录，最新结果超限时团队失败。长期大结果可按业务需要传递 Artifact 引用。其他 `TeamStrategy` 也可显式启用 `turn_history`，从 `TeamRequest.turns` 读取逐次业务结果。`results` 仍是每位成员最近的结果，`completed_calls` 仍记录所有已完成调用的身份。

每次只推进一个子 Run，成员的工具审批、取消和预算由原执行后端处理。SQLite 重开或 Temporal Worker 替换后，团队从原有子 Run 的已采纳结果继续。窗口限于当前 Team Run，包含成员最终业务输出，GraphState 的更新内容继续由独立 `state_access` 控制。

## 用模型选择下一位成员

`ModelSelectorTeam` 将每次选人交给指定的无工具 Agent。选人子 Run 接收原任务、候选名单和描述、近期已确认业务结果以及 `may_finish`。它返回 `{"kind":"select","member":"reviewer"}` 或 `{"kind":"finish"}`。团队按原候选范围校验选择，再把原任务和近期业务结果交给选中的成员。`finish` 需要已有业务结果，团队采用最新的原业务结果。达到轮次上限时也使用该结果。

```python
from relf_agent import AgentSpec, ModelSelectorTeam, TeamSpec

team = TeamSpec(
    "draft-review",
    {
        "writer": AgentSpec("writer", "结合已有审阅意见起草或修订。"),
        "reviewer": AgentSpec("reviewer", "核对最新稿件并提出审阅结论。"),
        "chooser": ModelSelectorTeam.selector_agent(provider="chooser-model"),
    },
    strategy="model-selector",
    strategy_config={
        "selector": "chooser",
        "descriptions": {
            "writer": "起草或修订稿件",
            "reviewer": "检查稿件并给出结论",
        },
    },
    max_steps=8,
    turn_history=3,
    child_budget=4,
)
```

在 Profile 中注册 `chooser-model`，为选择者指定支持结构化响应的 Provider。使用 `chat-completions` 的 `json_mode = true` 时，默认选择指令已包含 JSON 说明，自定义指令也需明确要求 JSON。用 `selector_agent` 设置专用指令和版本，或声明自己的无工具、单决策 `AgentSpec`。直接装配可在 `team_strategies` 映射中注册 `"model-selector": ModelSelectorTeam()`。Local 和 Temporal 的 TOML catalog 可使用以下组件配置。

```toml
[profiles.components.team_strategies]
adapter = "model-selector"
```

每轮最多创建一个选人子 Run 和一个业务子 Run，均计入原 `max_steps`、并发和预算。`max_steps` 为 2–256 内的偶数。`turn_history` 只计算业务子 Run，沿用 32 KiB 结果窗口。默认有多个业务成员时，下一轮候选排除上一位成员。设置 `allow_repeat = true` 可允许连续选择。`descriptions` 可省略，指定时按已声明的业务成员填写，每项最多 512 字符。

选择者可按 `state_access` 读取获授权的状态字段，写权限留给业务成员。每次模型选人都通过原 Agent Run 保存回执和用量，随后由团队采纳。Worker 替换后复用已采纳的选择，成员审批、取消和恢复走同一套父子 Run 契约。[AutoGen 的模型选人模式](https://microsoft.github.io/autogen/stable/user-guide/agentchat-user-guide/selector-group-chat.html)

## 让主 Agent 调用专家

`AgentToolTeam` 将注册专家呈现为模型的原生函数。主 Agent 选择专家并生成
符合参数 Schema 的调用。每个调用由原 Team 托管为独立子 Run，完成后按原
模型调用 ID 回传专家结果。主 Agent 用这些结果生成最终答复，也可以直接回答。
一个模型决定可提出多个专家调用，Team 按 `max_concurrency` 调度。
[OpenAI Agents SDK 的主 Agent 编排](https://openai.github.io/openai-agents-python/multi_agent/#core-sdk-patterns)

```python
from relf_agent import AgentSpec, AgentToolModelProvider, AgentToolTeam, TeamSpec

product_input = {
    "type": "object",
    "properties": {"product": {"type": "string"}},
    "required": ["product"],
    "additionalProperties": False,
}
team = TeamSpec(
    "product-assistant",
    {
        "manager": AgentToolTeam.manager_agent(provider="manager"),
        "stock": AgentSpec("stock", "根据 product 查询库存。", tools=("read_stock",)),
        "pricing": AgentSpec("pricing", "根据 product 查询价格。", tools=("read_price",)),
    },
    strategy="agent-tools",
    strategy_config={
        "manager": "manager",
        "tools": {
            "stock": {"description": "查询库存", "parameters": product_input},
            "pricing": {"description": "查询价格", "parameters": product_input},
        },
    },
    max_steps=7,
    turn_history=7,
    max_concurrency=2,
)

# manager_model 是已配置的无状态文本及函数调用 Provider。
providers["manager"] = AgentToolModelProvider(manager_model)
team_strategies = {"agent-tools": AgentToolTeam()}
# 将 providers、已注册业务工具及 team_strategies 交给 Local 或 Temporal Runtime。
# 使用 runtime.create_agent(team).submit(...) 执行。观察与审批沿用 AgentRun API。
```

目录中的函数名与 Team 的专家别名一一对应。专家收到原函数参数对象。专家可选用
各自的 Provider、工具和审批策略。函数调用仅声明要执行的专家及参数，父 Team
在派发前校验名单、Schema、调用 ID 和剩余步骤。审批、取消、额度及恢复由原执行
权威处理。用 [运行树订阅](agent-stream-updates.md#观察运行树) 观察专家的原事件。

也可用 Local 或 Temporal 的 Profile 装配相同组合。

```toml
[profiles.components.team_strategies]
adapter = "agent-tools"

[profiles.providers.manager]
adapter = "agent-tools"

[profiles.providers.manager.config.provider]
adapter = "chat-completions"
config = { model = "YOUR_FUNCTION_CAPABLE_MODEL" }
```

`max_steps` 为 3–32，包含主 Agent 和专家的每个子 Run，并为最终主 Agent
保留一步。`turn_history` 取同值。使用 Team 的 32 KiB 转录窗口，超过窗口时会
拒绝继续编排，避免把缺少调用来源的结果交给模型。大结果可由专家保存在产物存储，
返回供主 Agent 使用的短摘要或引用。当前组合使用无共享状态的 Team 和无状态
文本函数协议。Chat Completions HTTP 协议夹具与真实 Temporal 服务的验证见
[验收记录](../architecture/reviews/2026-12-02-agent-tool-team.md)。

### 跟读主 Agent 与专家的进度

给主 Agent 的 Provider 声明加上 `stream`，用异步 Profile 装配既有的
流式适配器。SDK 直接注入时，先创建并持有
`StreamedModelProvider(manager_model)`，再将它传给 `AgentToolModelProvider`。
Runtime 结束后按[流式组件生命周期](agent-stream-updates.md#重连恢复与关闭失败)关闭该包装器。

```toml
[profiles.providers.manager.config.stream]
chunk_chars = 128

[profiles.components.stream_updates]
adapter = "bounded"
```

主 Agent 的文本增量和专家子 Run 的工具进度可从同一运行树读取。
需要展示主 Agent 正在生成的函数参数时，将 `include_tool_arguments = true`
显式设在 `stream_updates.config`。参数增量用于展示，完整响应提交后才有
可采纳的委派。用 [人工操作停点](agent-stream-updates.md#在需要人工处理时暂停观察)
排空当前事件并查看专家的原审批，处理后按原游标继续跟读。
本地审批、专家输入和跨进程恢复可按[主 Agent 调用专家对照](agent-tool-comparison.md)复现。

### 在专家启动前审批

对需要审批的专家使用 `SpecialistApproval.wrap()`。主 Agent 通过原参数 Schema 后，审核方能看到专家名称及待传参数。批准后才启动原专家。拒绝时，主 Agent 收到对应原函数调用 ID 的 `{"error":{"code":"approval_rejected"},"executed":false}`，可以回答或选择其他已注册专家。专家内部业务工具继续使用各自的审批策略。

审批节点核对原委派参数、原工具调用和已采纳的审批结果。宿主策略可拦截这次调用。准备或采纳阶段改写参数、调用标识或批准结果会触发 `definition_mismatch`，专家保持未启动。

```python
from relf_agent import AgentSpec, SpecialistApproval, ToolRegistry

pricing = AgentSpec("pricing", "根据 product 查询价格。", provider="pricing-model")
members["pricing"] = SpecialistApproval.wrap(pricing)
providers["specialist-approval"] = SpecialistApproval()
tools = ToolRegistry.combine(tools, SpecialistApproval.tools())
```

`wrap` 返回可序列化的 `GraphWorkflowSpec`，其中派发前置节点使用固定只读工具 `review_specialist`。可将生成的定义写进团队的原成员位置。Local／Temporal Profile 使用以下组件。若已有工具来源，用[工具 bundle](managed-tools.md#在一个-profile-组合多个工具来源)合并。

```toml
[providers.specialist-approval]
adapter = "specialist-approval"

[components.tools]
adapter = "specialist-approval"
```

在根 Run 调用 `wait_for_control()`，从控制项的 `ref` 重连到审批所属 Run，以原 `action_id` 和 `digest` 批准或拒绝。复用同一 `command_id` 可取回原回执。根 Run 取消沿原运行树传播。前置图使用既有层级和容量，纯规则审批阶段及其确认工具使用零执行额度。项目仍按既有图与受管理组件组合支持范围运行。

## 由成员发起的交接

当前开发源码提供可选的 `HandoffTeam`。入口成员收到原任务。成员通过结构化最终输出选择交接 `{"kind":"handoff","target":"billing","input":{"case":"A"}}`，或完成团队任务 `{"kind":"finish","result":...}`。交接成员只收到 `input` 字段。团队的最终结果是 `result` 字段。

```python
from relf_agent import AgentSpec, HandoffTeam, TeamSpec

billing_input = {
    "type": "object",
    "properties": {"case": {"type": "string", "minLength": 1}},
    "required": ["case"],
    "additionalProperties": False,
}
triage = AgentSpec(
    "triage",
    "判断是否需要账务处理。交接时只传递非空字符串 case。",
    output_schema=HandoffTeam.output_schema("billing"),
)
billing = AgentSpec(
    "billing", "处理账务并返回结果。", output_schema=HandoffTeam.output_schema()
)
team = TeamSpec(
    "case-review",
    {"triage": triage, "billing": billing},
    strategy="handoff",
    strategy_config={
        "entry": "triage",
        "routes": {"triage": ["billing"]},
        "input_schemas": {"billing": billing_input},
    },
    child_budget=4,
)
```

通过 `LocalEngine(team_strategies={"handoff": HandoffTeam()})` 或 Temporal 编排装配中的同名策略启用。Local 和 Temporal 的 Profile 均可声明。使用 TOML catalog 时，将以下配置加入对应的 `[[profiles]]`：

```toml
[profiles.components.team_strategies]
adapter = "handoff"
```

策略按 `routes` 检查每次交接，任一时刻只推进一位成员。默认每位成员最多运行一次。`output_schema` 帮助模型生成指令，路由仍以团队配置为准。Local 与 Temporal 使用各自持久化的子 Run 结果继续交接。审批和取消沿用原 Run，重连后可通过[跨 Run 增量观察](agent-stream-updates.md)获取实际审批持有者的 `RunRef`。

`strategy_config.input_schemas` 可为任意注册成员声明 JSON Schema。Schema 可以引用同一声明内的 `$defs` 或嵌入资源。Local 根 Run 和 Temporal 无会话根 Run 提交时会预检内置 `HandoffTeam` 的接收方 Schema，包括嵌套团队。无法解析的引用会在任何成员启动前返回 `ValidationError`，附带接收成员名。要修正普通 Temporal 提交中的 Schema，请为修正后的请求使用新的 `command_id`，原 ID 可能已由命令 Registry 登记。Temporal Session 的新建和空闲重绑也会预检。[Session 校验与恢复](temporal-sessions.md#串行-turn观察与关闭)

为入口成员声明 Schema 时，派发前校验原任务。其他成员派发前校验交接的 `input`。实际输入校验失败会结束 Team，目标成员及其工具不会启动。`HandoffTeam.output_schema()` 描述发出方的交接指令。省略 `input_schemas` 时成员可以接收任意 JSON 值。

### 允许有限次数的回访

需要 `triage → billing → triage` 时，将 `billing` 的输出 Schema 声明为 `HandoffTeam.output_schema("triage")`，并将下列字段加入同一 `TeamSpec`：

```python
max_steps=3,
strategy_config={
    "entry": "triage",
    "routes": {"triage": ["billing"], "billing": ["triage"]},
    "input_schemas": {"billing": billing_input},
},
```

`max_steps` 为 1–256，包含入口执行。Temporal 也会检查宿主 `max_children`。达到上限后，最后一位成员仍可返回 `finish`，继续交接会使 Team 结束为失败。每次回访都使用独立的持久子 Run，保留各自输入、预算和审批。交接完成的先后和原回执可在根 Run 的诊断中追踪。配置 `completion_policy` 时，按[单次调用的证据路径](parent-completion.md#验证回访的原始回执)引用各次回访。

同一字段也可用于自定义 Team 策略。启用时 `TeamRequest.completed_calls` 提供按派发顺序排列的已完成 `{id, member}`，`results` 提供每位成员最近完成的结果。后续提案的调用 ID 必须唯一。

### 人工成员

把 `UserInputProvider` 绑定到普通 Team 成员，即可在没有模型凭据的情况下
让团队等待结构化回答。团队通过原成员结果把 `reply` 传给后续成员。
[组件装配与回执](user-input.md#无需模型的人工输入成员)

### 团队共享状态

共享字段允许在声明后显式重置，后续更新继续使用原 reducer。[字段重置](static-workflows.md#显式重置共享状态字段)

`TeamSpec` 可以声明 [GraphState](static-workflows.md#共享状态与字段合并) 和每位成员的 `state_access`。以下字段可加入前面的 `TeamSpec`：

```python
state=GraphState(initial={"notes": [], "total": 0}, reducers={"notes": "append", "total": "sum"}),
state_access={
    "triage": {"read": ["notes"], "write": ["notes"]},
    "billing": {"read": ["total"], "write": ["total"]},
},
```

从 `relf_agent` 导入 `GraphState`。每个成员收到 `{"input": 业务输入, "state": 可读字段}`。成员只有在 `write` 中声明了字段时才返回 `{"result": 业务结果, "state_update": 部分更新}`，无更新可返回空对象。交接成员可用 `HandoffTeam.output_schema("billing", writes_state=True)` 生成这层输出 Schema。`result` 继续承载原来的 `handoff` 或 `finish` 指令。接收方 `input_schemas` 只校验业务输入。

Local 与 Temporal 都从已确认的子 Run 结果重建状态。一个并行批次的成员看到同一版快照，更新在批次结束后按派发顺序合并。成员即使回访同一 Agent，状态更新仍以不同子 Run 的回执为准。未授权字段或非法更新使 Team 失败，后续成员不会启动。

`TeamRequest.state` 向宿主注册的自定义策略提供完整快照，`results` 提供剥离更新信封后的业务结果。成功的 Team 返回 `{"result": 团队结果, "state": 最终状态}`。`state_access` 控制注入给成员的状态字段，业务输入和交接 payload 由原策略与输入 Schema 约束。状态属于当前 Team Run。

成员可向配置了 [`merge_by_id`](static-workflows.md#按-id-合并记录) 的字段提交有序记录更新。成员的读写权限继续由 `state_access` 声明。

### 用 Python reducer 归并成员结果

当合并顺序影响结果时，用 `state_reducer_member()` 声明归并成员。
宿主通过 `register_state_reducer()` 固定函数版本，Team 通过
`state_reducer_members` 选择启用的成员。目标字段需要有初始值，并在
`state_access` 和 `GraphState.overwrite_fields` 中授予读取、写入和覆盖。

下面的示例用固定响应演示团队并行收集分数，再按 `high`、`low` 的顺序归并。

```python
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from relf_agent import (
    AgentSpec,
    GraphState,
    LocalEngine,
    ModelResponse,
    NodeExecutorRegistry,
    ReducerTeam,
    Runtime,
    SQLiteStore,
    TeamSpec,
    ToolRegistry,
    register_state_reducer,
    state_reducer_member,
)


class ScoreProvider:
    def __init__(self, score):
        self.score = score
        self.identity = {"kind": "score-fixture", "version": "1", "score": score}

    async def complete(self, messages, tools):
        return ModelResponse({"score": self.score})


def weighted_score(current, incoming):
    return 2 * current + incoming


async def main(path):
    executors = NodeExecutorRegistry()
    register_state_reducer(executors, weighted_score, name="weighted-score", field="score")
    definition = TeamSpec(
        "scores",
        {
            "high": AgentSpec("high", "Return your score.", provider="high"),
            "low": AgentSpec("low", "Return your score.", provider="low"),
            "combine": state_reducer_member(executor="weighted-score", field="score"),
        },
        strategy="state-reducer",
        strategy_config={"sources": ["high", "low"], "reducer": "combine"},
        state=GraphState({"score": "replace"}, {"score": 2}, overwrite_fields=("score",)),
        state_access={"combine": {"read": ["score"], "write": ["score"]}},
        state_reducer_members=("combine",),
        max_concurrency=2,
        child_budget=8,
    )
    engine = LocalEngine(
        SQLiteStore(path),
        providers={"high": ScoreProvider(3), "low": ScoreProvider(2)},
        tools=ToolRegistry(),
        workflow_executors=executors,
        team_strategies={"state-reducer": ReducerTeam()},
    )
    async with Runtime(engine, owned=True) as runtime:
        outcome = await runtime.create_agent(definition).run(
            {}, command_id="score-demo", terminal_only=True, wait_timeout=15, budget=48
        )
        assert outcome.snapshot.result == {"result": {"score": 16}, "state": {"score": 16}}


if __name__ == "__main__":
    with TemporaryDirectory() as folder:
        asyncio.run(main(Path(folder) / "runs.sqlite"))
```

使用 RuntimeProfile 时，将 `components.team_strategies` 的 adapter 设为
`state-reducer`，并用 `components.workflow_executors` 指向注册该函数的宿主工厂。
Temporal Worker 在同一 Release 下装配策略和执行器。需要人工审批时为执行器
设置 `requires_approval=True`，使用归并 Action 的 ID 和摘要审批。

自定义 Team 策略可返回 `team_reducer_call("fold", "combine", sources=("visit-1", "visit-2"))`。
每个来源都是已采纳且已结算的成功子调用 ID。每份业务结果需要包含目标字段。
需要回访成员时，设置 `max_steps`，并从 `TeamRequest.completed_calls` 获取各次调用 ID。
运行时读取当批状态和原成员结果，并按声明顺序调用函数。归并得到的字段值
进入 Team 业务结果和共享状态，执行与恢复继续使用原有子 Run 和 Action。

## Plan → Execute → Verify → Replan

`DynamicWorkflowSpec` 的顺序 Plan 使用 `PlanProposal`。默认
`RulePlanner` 生成成员列表，`CompleteVerifier` 在 Local 和新 Temporal 执行中
取最后一步结果。使用 `plan_mode="dag"` 时采用 [DAG 输出绑定](dynamic-dag.md#默认完成结果与修订)。
已完成的 Temporal Plan 按其原 History 回放。

```python
from relf_agent import AgentSpec, DynamicWorkflowSpec, PlanProposal, PlanStep, Verification


class Planner:
    identity = {"kind": "business-planner", "version": "1"}

    async def plan(self, request, caller):
        return PlanProposal([PlanStep("research", "research", request.task)])


class Verifier:
    identity = {"kind": "business-verifier", "version": "1"}

    def verify(self, request):
        return Verification("succeeded", request.results[-1]["result"])


spec = DynamicWorkflowSpec(
    "business",
    {"research": AgentSpec("research", "Research")},
    planner="custom",
    verifier="custom",
    max_revisions=2,
)
# 注入 LocalEngine(planners={"custom": Planner()}, plan_verifiers={"custom": Verifier()})。
```

PlanningRequest 是脱离执行记录的不可变 JSON 快照；results 包含已完成 worker 的 id/member/result。PlanProposal 仅能调用 allowlist 中的成员，id 不能重复，输入为有限 JSON。每次修订创建新的逻辑调用，不能改写旧结果、效果或批准；Verifier 可返回 replan，达到次数/步骤/预算上限就失败。

ModelPlanner 注册固定 tool-free planner Agent，通过 AgentCaller 调用受管理子 Run，返回 steps JSON 后做同一校验。它不另写 Provider 循环，工具提案也不能被采纳为业务执行。planner 与 worker 的调用命名空间分离；模型规划同样占用步骤额度和父预算。要使用真实模型，配置 Provider，再注入 planners={"model": ModelPlanner(provider="alias")}；规则/fixture 测试不能证明模型规划质量。

自定义 async Planner 应只提出方案；caller 仅允许它声明的 @planner Agent，不允许提前执行业务 worker。并发 caller.call 也按父 max_concurrency 排队；已有未知/待恢复子调用占据耐久容量，不能改用另一个 ID 绕过上限。采纳计划后不能追加规划调用。外部副作用应由受管理 Agent/工具执行。纯 Verifier 不进行 I/O；通用异步/模型 Verifier 是后续独立能力。

## 父子身份、预算与控制

委派在同一 ExecutionStore 事务中预留父额度、提交子 Run、保存 parent_id/call_id 与父子链接；重放不创建第二个孩子。父 budget 为总上限，每个 child_budget 先整体 escrow，子预算只能花费该 cap。终态且实际调用静止后按已花费结算；未知 held 保留父预留。并发不足或某个 cap 大于剩余额度时保守拒绝，不能当作完整可嵌套账户体系。

子 Session 派生自父 Session/稳定 call ID，Scope 与父一致。子 Release 从首次接受就绑定 parent_call，直接继续子 Run 同样核验原父配置和链接；老于 dev14 的内核不能继续新的父/子 Run。原生 Agent/sequence/static graph 的旧请求/Manifest 不变；无自动迁移。

父 diagnostics 的 workflow.children 包含子快照；CLI inspect 显示子 Run 的观察命令。对实际子 Run 使用 approve/reconcile，然后 drive 原父 Run。父 pending 不伪造子批准对象。任一并行子 Run 失败时立即标记父失败并取消兄弟，阻止它们派发后续工具；驱动仍等待已开始调用结束，保留 Coordinator 与证据。父取消同样传播；不能用新 Run 替代未知业务写入。

保存的 received proposal 先于 PlanRevision 采纳；恢复消费已保存提案，ModelPlanner 的已完成子响应不重新调用模型。五个真实进程窗口验证提案接收、修订采纳、子提交、子完成和 Verify 后恢复，保持一个计划调用、一个 worker 调用和一个子 Run。

关闭时先完成/取消并 await 自己的驱动；真实线程未结束仍占有 Coordinator。取消等待不代表业务操作撤销，也不保证外部系统恰好一次。本地长期运行的全局容量、deadline 与企业 Scope 收窄仍待交付。嵌套编排、消息交接与 Temporal 在后续增量扩展，见下文。

## dev15 extension

The original flat mode and serialized members remain compatible. Explicit plan_mode=dag supports dependencies, conditions, bindings and durable CAS plan patches. Team/Dynamic members now accept Agent, sequence, graph, team and dynamic definitions with finite recursion, ancestor releases and budget settlement. See [DAG/nesting](dynamic-dag.md). MQ/A2A composition and the independently limited Temporal backend are documented in [handoff](remote-handoff.md) and [Temporal](temporal-execution.md); local orchestration is not silently moved to another authority.

## dev17 distributed composition

The explicit Temporal orchestration_release supports Agent-node Graph, Team, Dynamic flat/DAG and nested definitions, with registered strategies/planners/verifiers, RAG snapshots and immutable execution limits. See [distributed composition](temporal-composition.md); direct Tool/Transform graph nodes and shared Sessions remain refused.
