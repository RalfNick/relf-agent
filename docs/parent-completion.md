# Plan／Team 的业务完成验证

`completion_policy`把“成员已返回答案”和“父任务可以发布成功”之间的业务条件显式声明。它是可替换能力，复用原 Local Run／Temporal History 的执行权威。未选择政策的旧定义保持原行为。

政策包含纯 `ParentCompletionGate`，可以增加独立、受管理的 `ParentVerificationStage`。业务 gate 先检查真实子 Run、工具参数、回执和最终模型消费证据；只有 accept 才运行模型验证。模型可以拒绝或让 Plan 有界重规划，不能绕过 gate，也不能改写候选答案。

## 验证回访的原始回执

`TeamSpec` 同时声明 `max_steps` 与 `completion_policy` 时，校验的成员路径包含本次调用 ID。`HandoffTeam` 按访问顺序生成 `visit-1`、`visit-2` 等 ID。`triage → billing → triage` 可以要求分诊成员的两次调用都消费各自的检查回执：

```python
from relf_agent import ParentCompletionPolicy, ReceiptParentCompletionGate

policy = ParentCompletionPolicy(ReceiptParentCompletionGate([
    {"id": "initial-check", "member_path": ["triage", "@call", "visit-1"], "tool": "inspect_case"},
    {"id": "final-check", "member_path": ["triage", "@call", "visit-3"], "tool": "inspect_case"},
]))
```

将该政策注册到宿主的 `parent_completion_policies`。使用自定义 Team 策略时，路径中的 ID 取自实际 `ChildCall.id`。嵌套证据保留父路径，启用回访的嵌套 Team 在自己的成员名后继续附加 `@call` 与调用 ID。既有普通 Team／Plan 的成员路径保持原格式。

`max_steps` 计算业务调用。可选模型复核另占一个子 Run 位置，使用政策的 `verifier_budget`，父级预算仍负责实际预留。Temporal 配置模型复核时，宿主 `max_children` 至少比 Team 的 `max_steps` 多 1。缺少任一次所需回执时，业务 gate 拒绝候选，并跳过模型复核。

## 安装后的默认参考链路

安装本地构建的 wheel 后，以下命令可以在 checkout 外运行，无需模型密钥或远程服务：

```sh
python -m relf_agent.parent_completion_starter --kind plan
python -m relf_agent.parent_completion_starter --kind team --model-verification
python -m relf_agent.parent_completion_starter --kind plan --task '{"dataset_id":"warehouse-a","target":null,"quantity":3}'
```

参考组合提供真实 Python 库存查询和整数计算工具、研究成员、写作成员及 `InventoryParentCompletionGate`。Plan 使用原 DAG，Team 使用原 Supervisor。默认三单位 wire 的总价为 1275 分；缺输入返回 needs_input，未知 SKU 返回 not_found，库存不足停止计算。报告包含原回执、gate/adopted 结论、子 Run 和额度。默认 Provider 是离线协议 fixture，`model_quality`始终为空；它验证链路和恢复，不代表模型质量。

`--db-path`可以保存运行证据。参考命令使用固定 command_id，同一输入重提取得原回执；更换输入时请使用新数据库，或在自己的 SDK 应用中为新请求提供新的 command_id。

```python
import asyncio
from relf_agent.parent_completion_starter import run_reference

report = asyncio.run(run_reference("team", model_verification=True))
assert report["state"] == "succeeded"
assert report["result"] == {"status": "completed", "total": 1275}
assert report["gate_verdict"]["status"] == "accept"
assert report["model_quality"] is None
```

调用 `run_reference(..., business_provider=provider, verification_provider=reviewer)`可以分别替换两个模型，客户端由调用者拥有并关闭。模型阶段固定为无工具的一次决策，必须返回 `{status,feedback,evidence_ids}`。实际 Provider 配置仍遵循[模型工具指南](sdk-model-tools.md)与[原生续接](model-continuation.md)；思考 Provider 需要原 continuation/history 装配。参考函数没有自动开启这些能力，使用原生思考协议时应显式构造 Runtime/Profile。

## 成员完成验证与固定评测

`member_verification=True` 显式给 researcher／writer 绑定
`InventoryMemberCompletionVerifier`：研究结果必须来自原 `inventory_lookup` 回执，完成报价
必须消费原 `calculator` 回执；缺输入、未知商品和库存不足仍如实停止。拒绝完成时复用原
有界反馈循环，不重新执行已采纳的工具。父级 gate 和可选独立 reviewer 保持原职责。
旧默认为 False，定义、额度和报告保持；启用后是新定义，请使用新数据库或原恢复工厂。

```sh
python -m relf_agent.parent_completion_starter --kind plan --member-verification --db-path ./plan.sqlite
python -m relf_agent.parent_completion_starter --kind team --member-verification --db-path ./team.sqlite
```

下面在安装后执行原五个库存案例，生成配置固定并且每个案例重复三次；更换 `kind`
分别验收 Plan／Team。客户端由宿主拥有，失败及未尝试项进入原评分分母。工具均只读，
写审批不适用；该集合不证明模型自主规划或任意团队质量。

```python
import asyncio
import os
import httpx
from relf_agent import DeepSeekChatProvider, EvaluationLimits, evaluate_orchestration

async def main():
    async with httpx.AsyncClient(timeout=45) as client:
        provider = DeepSeekChatProvider(
            os.environ["RALF_GENERATION_MODEL"],
            api_key=os.environ["RALF_GENERATION_KEY"],
            base_url=os.environ["RALF_GENERATION_URL"],
            client=client, json_mode=False, temperature=0,
            max_output_tokens=2048, timeout=45,
        )
        return await evaluate_orchestration(
            provider, kind="plan-and-execute", completion_gate=True,
            member_verification=True,
            limits=EvaluationLimits(max_cases=5, repeats=3, max_calls=96,
                                    max_output_tokens=2048, timeout_seconds=45),
            evidence_dir="./private-plan-evidence",
        )

report = asyncio.run(main())
```

CLI `relf-evaluate-orchestration --member-verification --completion-gate` 也支持原
已注册 Provider 配置；启用成员验证但未启用父级 gate 时在客户端创建前拒绝。原 JSON／TOML 能力绑定
可显式注册自定义 CompletionVerifier；参考政策仅约束库存业务，不成为所有 Agent 的默认。
阶段质量结果及支持边界见 [delivery-gates.md](delivery-gates.md)。

## SDK 和 TOML：接入自己的工具

下面的完整离线例子使用一个真实计算工具。先把 TOML 保存为 `completion.toml`；两个 demo adapter 由应用显式注册，框架不会根据字符串导入任意模块。

```toml
schema_version = 1
[default]
name = "business"
version = "1"

[[profiles]]
name = "business"
version = "1"
[profiles.providers.default]
adapter = "demo-worker"
[profiles.components.tools]
adapter = "demo-tools"
[profiles.components.team_strategies]
adapter = "defaults"
[profiles.components.parent_completion_policies]
adapter = "configured"
[profiles.components.parent_completion_policies.config.policies.checked.gate]
adapter = "receipt-rules"
[[profiles.components.parent_completion_policies.config.policies.checked.gate.config.rules]]
id = "calculated-total"
member_path = ["worker"]
tool = "calculator"
[profiles.components.parent_completion_policies.config.policies.checked.gate.config.rules.argument_bindings.quantity]
source = "task"
pointer = "/quantity"
[profiles.components.parent_completion_policies.config.policies.checked.gate.config.rules.argument_bindings.unit_price_cents]
source = "task"
pointer = "/unit_price_cents"
[profiles.components.parent_completion_policies.config.policies.checked.gate.config.rules.output_bindings."/total"]
source = "candidate"
pointer = "/total"
```

将以下程序保存为 `completion_demo.py`，在相同目录执行 `python completion_demo.py`。输出为 `succeeded {'total': 1275}`。重复执行使用原持久化回执。

```python
import asyncio
import json
from relf_agent import (
    AgentSpec,
    ComponentRegistry,
    ModelResponse,
    RuntimeBuilder,
    TeamSpec,
    ToolCall,
    ToolRegistry,
    ToolSpec,
    load_catalog,
)


class DemoWorker:
    identity = {"kind": "demo-completion-worker", "version": "1"}

    async def complete(self, messages, tools):
        receipts = [m for m in messages if m["role"] == "tool"]
        if receipts:
            return ModelResponse(output=json.loads(receipts[-1]["content"]))
        task = json.loads(messages[1]["content"])["task"]
        return ModelResponse(tool_calls=(ToolCall("calculator", task),))


def business_tools(config, context):
    registry = ToolRegistry()
    registry.register(
        ToolSpec(
            "calculator",
            "Multiply quantity by integer unit price.",
            {
                "type": "object",
                "additionalProperties": False,
                "required": ["quantity", "unit_price_cents"],
                "properties": {
                    "quantity": {"type": "integer", "minimum": 1},
                    "unit_price_cents": {"type": "integer", "minimum": 0},
                },
            },
            effect="read_only",
        ),
        lambda args, context: {"total": args["quantity"] * args["unit_price_cents"]},
    )
    return registry


async def main():
    registry = ComponentRegistry()
    registry.register("provider", "demo-worker", lambda config, context: DemoWorker())
    registry.register("tools", "demo-tools", business_tools)
    profile = load_catalog("completion.toml").default
    definition = TeamSpec(
        "invoice",
        {
            "worker": AgentSpec(
                "worker",
                "Use calculator and return its actual result.",
                tools=("calculator",),
                max_decisions=2,
            )
        },
        completion_policy="checked",
        child_budget=4,
    )
    async with await RuntimeBuilder(registry).abuild(profile, "completion.sqlite") as runtime:
        handle = runtime.submit(
            definition, {"quantity": 3, "unit_price_cents": 425}, command_id="invoice:1", budget=5
        )
        result = await runtime.drive(handle.run_id)
        print(result.state, result.result)


asyncio.run(main())
```

所有参数及输出绑定都比较真实已采纳工具 Action 的值。仅返回正确总数、使用错误计算参数、引用另一 Run 的回执、或未把结果提供给最终模型，均不满足这条规则。规则可声明候选与工具结果 Schema、条件 `when`、必需成员和停止策略。

## 替换 gate 和模型阶段

SDK 直接注册 `parent_completion_policies={name: ParentCompletionPolicy(gate, ...)}`；Profile 使用 `configured`声明。gate 的 `verify(request)`是同步纯函数，返回 `ParentCompletionVerdict`。请求是脱离副本的有限 JSON，包含 task、candidate、已采纳 plan、业务子 Run、真实回执和剩余额度；验证器不能自己读取任意 Run。

`ModelParentVerificationStage(provider="reviewer")`提供默认无工具验证 Agent。将它放入 `ParentCompletionPolicy(..., model_stage=stage, verifier_budget=1)`，并注册 `reviewer` Provider 即可。Profile 的 `model_stage`使用 adapter `model`及对应构造配置。Provider/context ref 使用原 `AgentBindingDescriptor`，缺 alias/ref 或不合适的继承 context 会在 owned 资源创建前拒绝。默认模型阶段关闭 Session、事实、知识、自动记忆、Artifact、Workspace、Skills、Sandbox 和 leaf verifier，避免隐藏辅助调用；可以显式选择纯 context ref。

自定义 `ParentVerificationStage`提供固定 `agent`、纯 `prepare(request)`及纯 `interpret(request,output)`。Agent 必须 tool-free、一次有界决策并使用公共 Verdict Schema；实际模型 I/O、预算、取消及结束证据由原 child Run 承担。自定义阶段可以显式使用独立 Session／原生历史，仍需原绑定、宿主许可、预算和生命周期契约。任何 async、generator、惰性上下文管理器或非法返回值均拒绝。

验证阶段当前接受实际内建 ContextAssembler，或使用内建字符／UTF8估算 counter、WholeGroupBudgeter及可选Excerpt的 BudgetedContextAssembler。opaque自定义reader／counter／summarizer不能凭identity自报纯性；artifacts继承也不豁免。业务Agent的通用Context扩展端口保持，验证输入可用纯prepare独立定制。

`member_path` 是两个后端一致的逻辑成员路径。根成员为 `["worker"]`，嵌套成员追加名称，顺序步骤追加 `["steps","0"]`，图节点追加节点 ID。AgentBinding 使用独立的配置地址。

## 校验自定义节点回执

Team 或动态 Workflow 的成员可以是含 `GraphNode(executor=...)` 的图。给根定义选择
`completion_policy="checked"`，并将政策与节点执行器一起注册到 LocalEngine 或
TemporalRuntime。假设成员名为 `calculation`，图内节点 ID 为 `compute`，节点注册
为 `quote`，可以用同一条规则检查两个后端的结果。

```python
from relf_agent import ParentCompletionPolicy, ReceiptParentCompletionGate

policy = ParentCompletionPolicy(ReceiptParentCompletionGate([
    {
        "id": "quote",
        "member_path": ["calculation", "compute"],
        "tool": "__relf_node__:quote",
        "require_consumed": False,
        "argument_bindings": {"input": {"source": "task", "pointer": ""}},
        "output_bindings": {"/total": {"source": "candidate", "pointer": "/total"}},
    },
]))
parent_completion_policies = {"checked": policy}
```

规则比较原节点的 `input` 与完整任务，并核对候选 `/total`。节点回执来自已停止、
已结算的原 Action。纯 executor 的 `consumed_by` 为空，因此该规则显式设置
`require_consumed=False`。验证拒绝时，根 Run 记录原 verdict，已确认的节点写入仍可
通过原效果键和回执审计。

[Temporal 配置与验收](temporal-managed-nodes.md#让父流程验证节点回执)

## 从备用分支恢复后验证结果

当 Team 成员图采用备用分支，或静态图、动态 DAG 达到声明的成功数门槛时，父级验证请求使用图采纳为成功的业务结果和工具回执。后继节点的输入仍由图的依赖和绑定规则决定。排除一个失败分支前，执行权威会核对已结算的原始子调用，并确认可替代只读节点有确定失败或节点输出 Schema 校验失败。

例如，`receipt` 主节点提供的结果未通过 Schema，而 `fallback` 完成了原工具操作，验证规则可以绑定 `fallback` 的成员路径与回执。若规则仍要求 `receipt` 的业务回执，`ReceiptParentCompletionGate` 会拒绝本次候选。两条路径的原调用、响应和效果记录可通过原 Run 与事件诊断。旧 Temporal History 和已经冻结的 Local 验证请求按各自原有采纳规则恢复。

[恢复与回放验收](../architecture/reviews/2026-12-02-recovered-parent-evidence.md)

## 用只读执行器复核父级结果

如果纯 gate 通过后还要查询外部回执或调用规则服务，可注册一个异步
`NodeExecutor`，并将它选为 Team 或动态 Workflow 的验证阶段。执行器接收
冻结的 `ParentCompletionRequest` 字典和自己的节点配置，返回既有 verdict
Schema 的 JSON。证据 ID 必须来自本次请求。团队可返回 `accept` 或
`reject`，动态 Workflow 还可按原限制请求 `replan`。

```python
from relf_agent import ExecutorParentVerificationStage, ParentCompletionPolicy

parent_completion_policies = {
    "checked": ParentCompletionPolicy(
        gate,
        executor_stage=ExecutorParentVerificationStage("audit", config={"max_total": 6}),
        verifier_budget=2,
    ),
}
```

`gate` 是已有的纯验证规则。`audit` 须登记在同一 Runtime 的
`workflow_executors`，其效果类型须为 `read_only`，节点额度须在
`verifier_budget` 内。选择 `executor_stage` 时，政策只能有这一种受管理
验证阶段。已有的节点审批、授权、取消和恢复规则随原 Action 生效。
例如额度复核通过时可返回
`{"status": "accept", "feedback": null, "evidence_ids": ["<本次请求中的回执 ID>"]}`。
接入方式见[注册节点执行器](managed-async-nodes.md#sdk-注册与完整-json)。

已有 Profile 也可直接引用注册名，`adapter` 使用 `executor`。

```toml
[profiles.components.parent_completion_policies.config.policies.checked.executor_stage]
adapter = "executor"

[profiles.components.parent_completion_policies.config.policies.checked.executor_stage.config]
executor = "audit"
config = { max_total = 6 }
```

验证子 Run 只执行一个有固定输出 Schema 的节点。外置 Session 模式下，
验证图沿用父级会话身份以登记子 Run，实际执行器收到冻结证据与节点配置。
验证的 Action 回执保留在自己的 Run，父流程的业务回执及会话正文继续按
原成员归集。

## 查看验证阶段和裁决

接入原 Local 或 Temporal Runtime 后可直接检查父 Run 的验证进度。

```python
run = await runtime.aattach(saved_run_ref)
inspection = await run.parent_completion()

if inspection is not None:
    for revision in inspection.revisions:
        print(revision.revision, revision.phase, revision.decision)
        if revision.verifier_run_id is not None:
            verifier_ref = await runtime.areference(revision.verifier_run_id)
            assert verifier_ref.release_digest == revision.verifier_release_digest
```

返回值提供父 Run 的状态版本、原策略、按规划修订排序的记录、原来源摘要
和已采纳的证据 ID。等审批时，阶段可为 `child_pending`，此时有节点 Run
身份，裁决尚未采纳。需要审批时继续使用 `pending()` 发现原 Action。
未配置父级验证的 Run 返回 `None`。已配置但尚未开始验证时，
`revisions` 为空。

Local 的 `relf --db ./run.sqlite inspect <run_id>` 也显示同一摘要，
纯文本模式用 `--format text`。HTTP 宿主可显式启用
[`tasks/parentCompletion`](http-run-controls.md#inspect-parent-verification)。
摘要只投影元数据，任务、候选、回执内容和反馈留在原授权记录中。查询
沿原 Scope，原验证子 Run 和业务状态保持原有执行方式。

## 恢复与运行限制

原权威分别保存 source、稳定 verifier child 意图、已接收 proposal 和已采纳 verdict；固定子调用为 `rN.verifier.verdict`。恢复采纳已保存响应，不重新执行已完成模型或工具。Verifier 不进入业务 DAG、Team 结果及会话业务聚合，其实际结束、额度及显式原生历史仍受管理。

若 Temporal 验证节点在 Worker 失联后显示待核验，可用审批时记录的节点
`RunRef` 和 `action_id` 查询效果回执。

```python
await engine.reconcile(
    node_ref.run_id, action_id, command_id="recover-original-audit", query=True
)
```

已持久化的结果和原执行结束证据可恢复父级采纳。未取得结果或结束证明时，
诊断会保留原义务。取消后仍可用原 Run 查询该义务。
[Worker 失联验收](../architecture/reviews/2026-12-02-executor-verifier-worker-loss.md)

在公共部署准入下，业务结果采纳和容量回收可能先后完成。
`await engine.root_capacity()` 观察当前 Scope 的占用，Registry 核对整棵
Run 树的部署调用结束证据。[部署准入验收](../architecture/reviews/2026-12-02-deployment-verifier-worker-loss.md)

Plan 的 replan 把有界 feedback 放进下一次真实 `PlanningRequest`，受 max_revisions、max_steps、host child/concurrency/depth 和原 credits 限制。Team 只支持 accept/reject，不自动重派成员。调用超时、unknown、审批未结束或 handler 仍活跃不能当成功证据；取消等待真实 child 停止，迟到响应保存并计量，不发布父成功。

source冻结期间外部DAG patch会拒绝，避免验证旧候选时悄悄改变业务计划；有界内部replan仍走原流程。needs_input／refused保留真实规划结论，不引用无关的旧工作。反馈只用于紧接的一轮规划，之后普通Verifier再次replan不会复用过期字段。采纳与最终发布会独立复核原计划和业务来源，合法的验证／Session结算不能掩盖其他预算变化。

新政策使用显式版本门槛：Local local-8／bound parent local-bindings-16；Temporal policy registry 发布 binding_protocol9、parent_completion_protocol1，由原 History 分支及纯 gate Activity 管理。旧 Worker 不执行新定义；未选中政策的旧 Local 定义和旧 History 保留原路径。

## 独立评测和能力边界

```sh
relf-evaluate-orchestration --offline --kind plan-and-execute --completion-gate --repeats 3
relf-evaluate-orchestration --offline --kind team --completion-gate --repeats 3
```

显式评测模式保留原业务 oracle、实际参数／结果／消费／停止检查，新增当前 revision lineage 和门禁采纳检查。旧报告默认不变化。历史修订的好回执不能替代当前任务证据；原错误尝试仍保存，不能删除以提高分数。

本批只验收有限 literal 工具证据及固定业务参考组合。摘要／Artifact 投影不作为完整 literal 消费证明；需要明确业务语义的查询、RAG答案和自由文本正确性仍应实现自己的 gate。离线 fixtures、MockTransport 和实际 Temporal 服务恢复均不证明真实模型质量或外部采用。完整 R10／H3／M1／R01–R26及对等框架比较继续开放。
