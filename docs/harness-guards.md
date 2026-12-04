# Harness 请求与决策校验

`GuardedHarness` 将应用的同步校验规则接入现有 Harness。可显式用于独立 `Agent`，也可作为 Local 或 Temporal 的 `harness` 组件登记。以下库存规则限制准备好的模型请求体积，并约束查询提案中的业务参数。

```python
import json

from relf_agent import Agent, GuardedHarness, GuardrailRejected


class InventoryGuard:
    identity = {"kind": "inventory-guard", "version": "1", "max_chars": 12000}

    def validate_request(self, spec, request):
        if len(json.dumps(request.messages, ensure_ascii=False)) > self.identity["max_chars"]:
            raise GuardrailRejected("Inventory context exceeded the application limit")

    def validate_decision(self, spec, decision):
        for call in decision.tool_calls:
            if call.name == "lookup":
                sku = call.arguments.get("sku")
                if not isinstance(sku, str) or not sku.isalnum() or len(sku) > 16:
                    raise GuardrailRejected("Inventory lookup requires a valid SKU")


# model 和 tools 是应用已有的 Provider 和 ToolRegistry。
async with Agent(model=model, tools=tools, harness_policy=GuardedHarness(InventoryGuard())) as agent:
    outcome = await agent.run("查库存 A25", command_id="inventory-001")
```

`HarnessGuard` 要求两个同步方法和非空 JSON `identity`。成功返回 `None`。应用可以抛出 `GuardrailRejected`，在 Run 读取 `guardrail_rejected`。方法及规则配置会固定在 Release，变更规则时使用新版本和新 Run。

- `validate_request` 接收原 Harness 已准备的消息和工具描述。拒绝发生在这一轮主模型请求发送前。本轮主模型额度保持未消耗。摘要等上下文准备按其独立阶段先执行。
- `validate_decision` 接收 Harness 提议的最终输出或一组工具调用。拒绝会保存原模型响应和用量，结束 Run。该批提案里的工具都不会产生 Action 或进入审批。
- 校验器收到脱离原对象的副本。工具参数是模型提案里的值，之后由引擎执行参数默认值、Schema 与权限校验。工具执行时的规则仍可配置在原工具策略。

可把 `GuardedHarness(InventoryGuard(), harness=existing_harness)` 装入已有运行环境。包装工具筛选策略时，引擎会根据本轮实际提供给模型的工具描述再次校验。这条规则同样适用于模型续接开启的 Temporal Run。

在共享 Runtime 中，将策略交给 `LocalEngine(harness=...)` 或 `TemporalRuntime(harness=...)`。Profile 使用原组件工厂注册，例如 `registry.register("harness", "inventory-guard", factory)`，随后在 `components.harness` 选择 `{"adapter": "inventory-guard"}`。不同 Agent 可通过现有能力绑定选择自己的组件。[执行组件与装配](execution-components.md) · [Agent 能力绑定](agent-bindings.md)

OpenAI Agents SDK 提供 Agent 输入、输出及工具 guardrails。[OpenAI Agents SDK Guardrails](https://openai.github.io/openai-agents-python/guardrails/)

## 工具入参校验

用 `ToolRegistry.guard(name, guard)` 为已注册的普通工具增加业务约束。Local 和 Temporal 在采纳工具调用时，先补齐类型化默认值并验证 Schema，再把实际参数交给工具的规则。输入被拒绝时，调用在发起审批前失败，Run 记录 `guardrail_rejected`。实际派发时会根据同一登记再次校验。

```python
from relf_agent import GuardrailRejected, ToolRegistry

tools = ToolRegistry()

@tools.tool(effect="idempotent_write", requires_approval=True)
async def reserve_stock(quantity: int = 7):
    return await stock_service.reserve(quantity)

class ReservationLimit:
    identity = {"kind": "reservation-limit", "version": "1", "max_quantity": 3}

    def validate_input(self, spec, arguments):
        if arguments["quantity"] > self.identity["max_quantity"]:
            raise GuardrailRejected("Request exceeds the reservation limit")

tools.guard("reserve_stock", ReservationLimit())
```

输入规则实现同步的 `ToolInputGuard.validate_input(spec, arguments)`，接受时返回 `None`。规则接收已解析参数与工具定义的独立副本。发布身份固定规则的 JSON 配置与方法。规则应为纯检查，因为提案、恢复和派发可能多次核对同一组参数。通过原工具工厂返回登记后的 Registry 即可用于 Profile；`ToolRegistry.combine()` 保留随工具登记的规则。修改规则时为新运行发布新配置。

规则作用于普通 Tool，可与业务授权和人工审批一起使用。交互输入与受管理 Coding 沿各自契约运行。用下面的输出发布策略约束执行后的下游内容。关于同类切入点，见 [OpenAI Agents SDK Tool guardrails](https://openai.github.io/openai-agents-python/guardrails/#tool-guardrails) 和 [LangChain Tool middleware](https://docs.langchain.com/oss/python/langchain/middleware/custom#tool-call-monitoring)。

## 工具输出发布策略

用 `ToolRegistry.project_output(name, policy)` 为已登记的普通工具配置结果发布策略。它沿用原工具审批、Action 和效果回执，可用于 Local 和 Temporal Agent 的工具调用，也可用于 Local 和显式启用该能力的 Temporal 普通 Tool 图节点。Local 和 Temporal 的受管理节点可在 `NodeExecutorRegistry.register(..., output_policy=...)` 复用同一策略。

```python
from relf_agent import InputMap, ToolOutputPolicy, ValueRef

tools.project_output(
    "reserve_stock",
    ToolOutputPolicy(
        schema={
            "type": "object",
            "properties": {"reservation_id": {"type": "string"}},
            "required": ["reservation_id"],
        },
        projection=InputMap({"reservation_id": ValueRef(path=("reservation_id",))}),
        on_reject="fail",
    ),
)
```

`schema` 可选，用于检查原工具结果。该字段接受 JSON Schema 布尔值或对象，引用限于 Schema 内的本地指针。`projection` 可选，复用工作流的 JSON 绑定，`ValueRef` 默认从当前工具结果取值。只配置 Schema 时，校验通过会发布完整结果。配置随工具固定在 Release，原工具工厂可直接返回登记后的 Registry。

- `on_reject="fail"` 使 Run 记录 `guardrail_rejected`。已确认的写入及效果回执保留，拒绝内容不会作为下一轮主模型的工具消息。
- `on_reject="replace"` 发布固定的 `{"error": {"code": "guardrail_rejected"}}`，Agent 或 Workflow 可继续处理。
- Action 的 `result` 保留核验所需的原结果，`published_result` 记录下游内容。人工核验确认的结果也走同一策略。显式绑定补偿节点的 `$effect` 使用原效果证据。

该策略适用于结果采纳后的模型消息和上述 Workflow 节点输出。工具自行发送的进度增量、具备权限的 Action 读取和效果日志仍可能包含原内容，应分别配置其访问与披露。交互和受管理 Coding 沿各自的结果契约。父级完成验证接收发布后的工具结果，`consumed_by` 按子模型实际收到的发布消息取证。规则需要使用发布后可见的字段。

本轮新登记的策略使用发布协议 2。早期本机诊断包已接受的协议 1 保留原父级证据行为，继续按其既有 Release 恢复。需要在父级也限制字段时，用新策略提交新 Run。

Local 和 Temporal Profile 也可在 `tools/bundle` 中按最终工具名配置相同的
Schema、字段投影及拒绝处理。[Profile 配置](managed-tools.md#在-profile-中选择发布给下游的工具结果)

## 与 OpenAI Agents SDK 的同场景对照

使用同一库存写入工具、脚本模型和独立 SQLite 业务台账，比较 RELF
`0.1.0a8+alignment.20261204.56` 与 OpenAI Agents SDK 0.26.1。
六个场景各重复三次，两个框架共 36 项检查通过。

| 场景 | 实际观察 |
| --- | --- |
| 请求拒绝 | RELF 的请求规则与 OpenAI 的阻塞式输入 guardrail 都在调用模型前拒绝。 |
| 入参拒绝 | RELF 在登记审批前拒绝。该版本 OpenAI SDK 先返回审批，重新加载并批准后才执行工具入参规则。两侧均无业务写入。 |
| 工具结果拒绝 | 两侧各完成一次已批准的写入，均未将原工具结果发送给下一轮模型。RELF 的原效果回执仍可读取。 |
| 工具结果替换 | 两侧各写入一次，只把固定拒绝结果返回给后续模型。 |
| 最终输出拒绝 | 两侧都先完成一次已批准的写入，再拒绝最终输出。 |
| 正常通过 | 两侧均可重新加载已登记的审批，批准后各写入一次并返回结果。 |

实验使用本地 SQLite 和无网络模型夹具。OpenAI 输入校验显式设置
`run_in_parallel=False`。审批顺序为该 SDK 版本和本实验工具配置的观察值。
工具结果策略与最终输出策略在不同阶段生效。
[OpenAI Agents SDK 的 guardrails 边界](https://openai.github.io/openai-agents-python/guardrails/)

在包含 `evals/guardrail_comparison/` 的源码目录里执行。先在独立环境
安装要验证的 wheel 和对照依赖。入口会核对已安装轮子的哈希与模块字节。

```bash
python -m pip install /ABS/relf_agent-candidate.whl \
  -r evals/guardrail_comparison/requirements.txt
python -W error -m evals.guardrail_comparison \
  --wheel /ABS/relf_agent-candidate.whl --output /ABS/new-guardrail-report
```

输出包含逐场景的模型调用次数、审批次数、SQLite 写入列表和发布给模型的结果。
固定的九组框架对照仍使用原用例和门槛。
