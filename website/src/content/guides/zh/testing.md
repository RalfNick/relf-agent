---
title: 测试与评估
description: 运行离线应用回归、检查模型协议，并区分固定样例结果与真实任务质量。
locale: zh
slug: testing
sources: [docs/sdk-model-tools.md, docs/business-evaluation.md, docs/task-evaluation.md, docs/planning-evaluation.md, docs/agent-api.md, docs/completion-verification.md, docs/agent-stream-updates.md, docs/managed-tools.md, docs/node-adapter-contracts.md, docs/adapter-contracts.md, docs/fan-out-workflows.md, docs/bounded-loop-workflows.md, docs/http-tools.md, docs/current-delivery.md, docs/releases/0.1.0a22.md, docs/temporal-agent-api.md, docs/temporal-execution.md, docs/session-api.md, docs/managed-memory.md, docs/extending.md]
---

按[快速开始](/zh/docs/quickstart/)安装 SDK `0.1.0a22`，并激活对应虚拟环境。下面的离线示例使用固定 Provider，无需模型密钥、外部服务或 pytest。

## 先选择需要的证据

| 检查 | 回答什么问题 | 通过不能证明什么 |
| --- | --- | --- |
| 应用回归 | 在受控响应下，工具、输出断言、身份和恢复规则是否符合预期？ | 真实模型推理或任务质量。 |
| 模型协议兼容 | 此 Provider／端点是否正确处理本次文本、Schema、工具和流式契约？ | 通用智能或你的业务任务成功率。 |
| 任务评估 | 实际配置的模型／工具执行是否满足独立任务 oracle？ | 冻结任务之外的质量，或无关集成的生产验收。 |

日常检查保留确定性回归；切换 Adapter／端点时做协议检查；判断模型行为时，针对版本化业务案例运行真实任务评估。离线评估即使满分也保留 `model_quality: null`；模型兼容探针的离线和在线报告均保持该字段为 null。

## 一个完整的离线应用测试

创建新的工作目录：

```bash
mkdir relf-offline-tests
cd relf-offline-tests
```

将以下内容保存为 `test_app.py`。它使用自定义的结构化 `ModelProvider` 执行真正的受管理 Agent／工具循环，不调用外部模型。`complete` 先提出工具调用，再返回工具的真实结果。测试覆盖业务输出、持久工具完成证据和相同命令回放。

```python
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from relf_agent import Agent, ModelResponse, ToolCall, ToolRegistry


class OfflineProvider:
    identity = {"kind": "offline-application-test", "version": "1"}

    def __init__(self):
        self.calls = 0

    async def complete(self, messages, tools):
        self.calls += 1
        receipts = [m for m in messages if m["role"] == "tool"]
        if not receipts:
            return ModelResponse(
                tool_calls=(ToolCall("lookup", {"ticket": "INC-001"}, "lookup-1"),)
            )
        return ModelResponse(output=json.loads(receipts[-1]["content"]))


async def main():
    provider = OfflineProvider()
    tools = ToolRegistry()
    lookups = []

    @tools.tool(effect="read_only", description="Read a test ticket")
    def lookup(ticket: str):
        lookups.append(ticket)
        return {"ticket": ticket, "status": "open"}

    with TemporaryDirectory() as directory:
        async with Agent(
            model=provider,
            tools=tools,
            instructions="Read the ticket and return its status.",
            db_path=Path(directory) / "runs.sqlite",
        ) as agent:
            run = await agent.submit("Check INC-001", command_id="test-001")
            observed = await run.wait(wait_timeout=5)
            assert observed.snapshot.state == "succeeded", observed.snapshot.error
            assert observed.snapshot.result == {"ticket": "INC-001", "status": "open"}
            actions = [a for a in observed.snapshot.actions if a["kind"] == "tool"]
            assert len(actions) == 1 and actions[0]["status"] == "completed"
            replay = await agent.submit("Check INC-001", command_id="test-001")
            repeated = await replay.wait(wait_timeout=5)
            assert replay.ref == run.ref and replay.receipt == run.receipt
            assert repeated.snapshot.result == observed.snapshot.result
            assert provider.calls == 2 and lookups == ["INC-001"]
    print("PASS: tool result, durable completion, command replay; model calls=2")


asyncio.run(main())
```

在已激活的环境运行：

```bash
python test_app.py
```

预期退出码为 0，输出：

```text
PASS: tool result, durable completion, command replay; model calls=2
```

每次执行都创建新的临时数据库，并在删除前关闭 Agent。修改输入或定义须使用新命令 ID，不能删除生产数据库来绕过身份冲突。断言失败时进程返回非零，应先检查 `snapshot.state`、`.error`、`.actions` 和 `await run.pending()`，再判断是否修改预期。本例不实例化 HTTP Provider；下一步添加你自己的拒绝、审批、输入、取消和重启案例，操作闭环见[用户输入](/zh/docs/user-input/)和[恢复指南](/zh/docs/recovery/)。

## 检查模型适配器协议

在 `relf-offline-tests` 中执行：

```bash
relf-check-model
relf-check-model --offline > compatibility.json
python - <<'PY'
import json
with open("compatibility.json") as file:
    r = json.load(file)
print(r["status"], r["passed"], r["total"], r["calls"], r["model_quality"])
PY
```

第一个命令输出 `status: "not_run"`、`reason: "provider_not_configured"`、`calls: 0`，不读取模型密钥、不发请求。第二次的摘要为：

```text
completed 5 5 6 None
```

五个案例为 `text`、`structured`、`tool`、`stream`、`stream_close`，可用 `--cases text,tool` 选择子集。工具案例校验精确参数及持久的只读 echo 结果。提前关闭流的案例会有意留下 `waiting_reconciliation` Run，模型结果／用量未知；清理探针通过只证明消费者已关闭，不证明供应商已停止工作或退回用量。

需要可编辑的安装后项目时：

```bash
relf init my-model-check --template model-check
cd my-model-check
python -m agent_app
cd ..
```

该 starter 运行相同五项离线检查，将私有证据保存在 `my-model-check/.ralf/model-check`。重复运行须使用新证据位置，例如在 starter 内执行 `python -m agent_app --evidence-dir .ralf/model-check-2`。这是兼容检查程序，不提供应用 Engine 工厂。

真实兼容检查须另外显式启用，可能产生供应商费用。私下设置 `MY_MODEL_KEY`，将占位模型换成账号实际可用型号：

```bash
relf-check-model --adapter openai-responses --model YOUR_ACTUAL_MODEL \
  --api-key-env MY_MODEL_KEY --max-calls 6 --max-output-tokens 1024 \
  --timeout 30 --evidence-dir .ralf/private-live-compatibility-1
```

本命令至多允许六次模型调用尝试，并声明每次输出／await 上限；它不是金额硬上限，也不证明上游取消。其他适配器见 `relf-check-model --help`。通过只适用于所选端点、型号、适配器和案例，本页离线检查不代表已有在线验收。SDK 可 `await evaluate_model_compatibility(provider, cases=[...], limits=EvaluationLimits(...), evidence_dir=...)`，注入的 Provider 为借用资源。更多细节见 [SDK 兼容检查（中英混排）](repo:docs/sdk-model-tools.md#bounded-compatibility-checks)。

## 验证业务、RAG、Plan 和 Team 行为

在 `relf-offline-tests` 中运行以下安装后命令。它们以确定性离线 Provider 执行真实受管理循环，并用独立任务 oracle 验证结果：

```bash
relf-evaluate-business --offline --max-calls 16 \
  --evidence-dir .ralf/business-1 --report business.json
relf-evaluate-rag --offline \
  --evidence-dir .ralf/rag-1 --report rag.json
relf-evaluate-orchestration --offline --kind plan-and-execute --max-calls 32 \
  --evidence-dir .ralf/plan-1 --report plan.json
relf-evaluate-orchestration --offline --kind team --max-calls 32 \
  --evidence-dir .ralf/team-1 --report team.json
python - <<'PY'
import json
for name in ("business", "rag", "plan", "team"):
    with open(name + ".json") as file:
        r = json.load(file)
    print(f"{name}: {r['status']} {r['passed']}/{r['total']} "
          f"calls={r['calls']} model_quality={r['model_quality']}")
PY
```

各命令输出 JSON 报告，最后的摘要为：

```text
business: completed 8/8 calls=15 model_quality=None
rag: completed 8/8 calls=8 model_quality=None
plan: completed 5/5 calls=17 model_quality=None
team: completed 5/5 calls=17 model_quality=None
```

| 评估组 | 证据和边界 |
| --- | --- |
| Business | 八个工单服务案例校验独立业务状态、工具参数、审批／拒绝、停止、回放和终态重建。离线规则只提供回归证据。 |
| RAG | 八个案例校验答案、实际展示的来源／版本／正文支撑、停止和终态重连。离线散列 Embedding 是词项基线，`semantic_quality` 保持 null。 |
| Plan / Team | 各五个案例执行受管理 researcher／writer 子 Run，校验库存／计算器工具回执、参数、金额、先后证据和停止。离线 Plan 使用规则 DAG，Team 使用固定 Supervisor，不测量自主规划质量。 |

`--report` 必须是新文件，每批证据位置须是新的，重跑请更换路径。公开 JSON 不含原始提示／答案；私有 SQLite 证据包含原文并使用受限文件权限。离线失败应作为应用／协议／oracle 回归调查，不应因此直接启用付费模型；先查看各案例 checks／metrics 和原 Run 证据。

未传 `--offline` 或显式 Provider 时，这些评估器报告 `not_run`，不调用模型。任务评估退出码：全部通过或无配置默认展示为 0，案例未通过为 1，已配置但缺失／非法输入为 2。除退出码外还须检查 `status`，`not_run` 不是通过。

## 单独评估规划提案

`relf-evaluate-planning` 通过受管理 `ModelDAGPlanner` 子 Run 对提案评分，不执行被提议的业务 Worker。默认冻结套件有 20 个案例，仓库提供的离线响应 fixture 只覆盖三个。

安装后的安全默认命令为：

```bash
relf-evaluate-planning
```

预期为 `not_run`，共 20 个案例、零调用，`model_quality: null`。要执行下方的示例，先[安装固定源码](/zh/docs/installation/#安装固定源码)。在仓库根目录运行，示例文件位于仓库内。

```bash
relf-evaluate-planning --fixture evals/planning-fixtures.json \
  --max-cases 3 --max-calls 3 \
  --evidence-dir .ralf/planning-1 --report planning.json
```

预期字段为 `status: "completed"`、`passed: 3`、`total: 3`、`calls: 3`、`model_quality: null`，退出码 0。提案语义和 Schema 通过不能证明拟执行的 Worker 或最终答案成功。评分与分母规则见[规划评估（英文）](repo:docs/planning-evaluation.md)。

## 显式验收真实任务质量

协议检查通过后，再明确配置端点、模型、密钥与独立的新证据批次。例如下面是显式启用的有界真实业务评估，本指南没有运行它：

```bash
relf-evaluate-business --provider openai --model-env RELF_EVAL_MODEL \
  --base-url-env RELF_EVAL_BASE_URL --key-env RELF_EVAL_KEY \
  --max-cases 8 --max-calls 32 --max-output-tokens 2048 --timeout 60 \
  --evidence-dir .ralf/private-live-business-1 --report live-business.json
```

这些环境变量在本地设置，凭据不进入源码或报告。`--max-calls` 包含失败／未知结果的尝试；`--timeout` 限制客户端 await，可信代码和供应商执行须另有控制。执行 credits 不是货币。`--max-cost-usd` 会保守返回 `not_run`，因为通用契约不能保证计费硬上限。未知用量／费用保持 null。

重复业务测量可用 `--offline --repeats 3 --max-calls 48` 将同样八个样例运行三次；真实重复运行须另行明确调用额度。失败和未尝试项保留在分母中。重复只是同一任务的描述性测量，不是独立任务样本。对外声明质量前，应扩展你自己的版本化案例和独立业务 oracle。

继续阅读[业务评估（英文）](repo:docs/business-evaluation.md)、[完整任务评测](repo:docs/task-evaluation.md)和[完成验证](repo:docs/completion-verification.md)；或回到[连续应用教程](/zh/docs/app-tutorial/)，用 [API／CLI 参考](/zh/docs/api-reference/)定位失败。


## 验证新增应用与观察路径

先完成本页已有离线回归，再检查这些维护能力：

- [Agent 便捷入口](/zh/docs/models-tools/)：相同请求返回同一 Run，按 Snapshot 判定结果。
- [连续应用](/zh/docs/app-tutorial/)：生成 journey／customize，跨进程 Session、RAG 引用、Facts 与组件替换都保留原身份。
- [事件与展示流](/zh/docs/operations/)：游标只跨过已交付事件，重连只读观察；展示重放回到原事件，实际模型／工具调用为 0，不用断开的 UI 触发重复业务。
- [无模型 Tool 图](/zh/docs/workflows/)：默认流程和两次逐节点审批最终均为两个 Tool Action、0 个 Model Action、2 credits；重复控制不额外派发。
- 自有适配器故障：分别观察业务结果、实际处理器结束和资源关闭；关闭失败不得丢弃原 cleanup／租约，返回校验失败不得新建替代请求。

这些检查覆盖文档示例和部分执行契约。公开制品的验收见 [a22 交付记录](current-delivery:docs/current-delivery.md)。真实模型质量和实际服务组合需要按下文的方法验证。

## 回归验证会话、控制与写入恢复

[安装固定源码](/zh/docs/installation/#安装固定源码)后，在仓库根目录运行以下测试。使用独立环境和测试数据，无需真实模型或 Temporal Service。

```bash
python -m pip install -e '.[dev,temporal]'
python -m pytest -q \
  tests/test_runtime_registration_boundaries.py \
  tests/test_sqlite_obligation_index.py \
  tests/test_memory_pipeline.py \
  tests/test_temporal_agent_lifecycle.py \
  tests/test_temporal_agent_controls.py \
  tests/test_temporal_context_read_state.py \
  tests/test_temporal_effect_registration.py \
  tests/test_temporal_user_input.py
```

| 场景 | 要验证的结果 |
| --- | --- |
| SQLite 旧库升级、回滚和重开 | 原会话占用与未解决写入仍可查到，已完成且无待办的历史记录不参与逐条加载。 |
| 自定义策略和记忆提取 | 显式配置不会被默认组件覆盖。重放[偏好示例](/zh/docs/sessions-memory/)时只保留一条指定字段的 Fact。 |
| 延迟的审批和输入查询 | 已处理的请求不会因旧查询重新出现。等待超时后不重复提交。 |
| 读取超时与写入恢复 | 已获准的会话读取保留原 Turn。执行器或日志变化时，核验不会切换到新的业务实现。 |

这些测试使用本地环境和测试替身。上线前请在自己的 Temporal Service、Worker 和日志后端上另行验证重启、History 回放与回执恢复。

### 部署前还要验证哪些场景

[提交 `074b4ade19dc` 的 SDK CI](https://github.com/RalfNick/relf-agent/actions/runs/49283144323) 有四个用例未通过。以下是该次运行观察到的现象，复测时请记录 SDK 提交号和实际部署配置。

- **Connected Coding** 的两例取消测试在 Python 3.13 上等待模拟依赖就绪时超时。分开确认依赖是否已就绪、取消后资源是否已释放。
- **Temporal 与文件型 Artifact** 的图工作流在审批和重启场景中返回 `failed`。检查原 Run 及子任务能否恢复并到达 `succeeded`。
- **Temporal 动态图检查点** 在注册表协议 v4 下，源 Run 到达 `waiting_approval` 前已失败。先确认原任务能停在审批点，再验证分支能否独立继续。

## 验证新编排与 HTTP 接入

先运行[两个离线编排示例](/zh/docs/workflows/)。核对列表分发的稳定索引、迭代的停止条件，以及同一 Run 在审批、重启和回读时的调用数、回执和消耗。接入自己的 HTTP 写服务时，在隔离环境用同一 effect key 验证下游去重、响应丢失后的原任务恢复，以及空 204 对可空 Schema 的校验。Temporal 组合需另外在实际 Service 验证 Worker 恢复与 History 重放。

发布包检查与业务上线验证有不同的输入。用[工作流预览](/zh/docs/workflows/)检查声明，再执行一次离线任务核对实际分支。对带子 Run 的应用，验证暂停、关闭观察、重连续读和原 owner 回执。部署 Temporal 时，按实际版本和配置补验 Worker 更换及 History 回放。

## 检查自定义异步节点

固定开发源码增加 `node-executor`、contract version `1`、profile `core`。在独立的可写目录执行：

```bash
relf-check-adapter --role node-executor > node-default.json
relf-check-adapter --role node-executor --offline > node-offline.json
relf-check-adapter --role node-executor --offline --evidence-dir node-evidence-1 > node-evidence.json
```

第一条为 `status=not_run`，不运行 fixture 或连接服务；第二、三条显式执行包内独立 SQLite 参考的 N01–N10，成功报告为 `status=passed`。证据目录必须不存在，父目录须已存在且可写；重跑换新路径。`--offline` 的成绩属于参考组件，不证明自己的业务组件合格。

检查覆盖完整 JSON／独立 config、输入及配置 Schema 的派发前拒绝、输出失败后的原回执／结算、身份／方法漂移、未知结果、审批／预算、重复命令与 SQLite 重开，以及实际处理器取消／退出和关闭重试。它不认证写幂等、Temporal、跨进程业务供应端或真实任务质量。

替换自己的节点时，用 `AdapterContractSuite(role="node-executor")`、`NodeContractSession` 和显式 fixture 接入可处置测试环境；缺少所需控制端口为 `not_verified`，不能当成通过。fixture 只安排数据、故障和管理观察，不提供 Run／Action 回执或验收 verdict。Suite 只关闭明确列入 `NodeContractResource` 的 owned 资源；清理失败保留原 Suite／工作目录，在原事件循环重试 `aclose()`。

N10 的低层 `LocalEngine.drive` 调用方取消会沿原协议请求业务取消；不能把它套用到高层 `AgentRun.wait` 或事件订阅的只读观察取消。完整 fixture 端口与可编辑示例见[节点接入检查](repo:docs/node-adapter-contracts.md)，报告状态规则见[适配器契约](repo:docs/adapter-contracts.md)。
