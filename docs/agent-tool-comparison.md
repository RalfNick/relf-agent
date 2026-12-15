# RELF 与 OpenAI Agents SDK 的主 Agent 调用专家对照

两端共用确定性模型脚本、订单及 SQLite 业务台账。主 Agent 获得订单和一项私有备注，库存和账务专家只收到类型化的订单编号。库存专家返回可用状态。账务专家在执行结算前等待批准。主 Agent 汇总两位专家的结果。

RELF 使用 `AgentToolTeam`、专家子 Run、运行树订阅和原审批回执。OpenAI Agents SDK 使用 `Agent.as_tool()`、类型化参数、显式 `input_builder` 和专家的 `on_stream` 回调。应用保存 `RunState`，重启后加载原 interruption。两端均由自身执行路径读取进度与处理审批。[OpenAI Agents SDK 工具指南](https://openai.github.io/openai-agents-python/tools/#streaming-nested-agent-runs) · [人工介入](https://openai.github.io/openai-agents-python/human_in_the_loop/)

## 实测结果

macOS ARM64、Python 3.12.7，隔离安装 RELF 诊断 wheel `0.1.0a8+nodesessiondiag.38`、OpenAI Agents SDK `0.26.1` 和 `openai 3.61.0`。四个配对场景各重复三次，**24/24** 通过。另有 **3/3** 专家派发前审批探针通过。逐一核对了 48 个进程输出及对应业务台账。RELF wheel 的 SHA-256 为 `3ee6468fb35a9fb1d613e03b5bd8491bd95c068d8e85d721556de143dcb5f16d`。[评测报告](../evals/results/relf-openai-agents-tools-20261202.json)

| 场景 | RELF | OpenAI Agents SDK |
| --- | --- | --- |
| 等待审批 | 收到主 Agent、库存和账务的原增量，停在 `release_order` | 收到相同的三段增量，停在 `release_order` |
| 冷启动后批准 | 发起一次结算并返回业务回执 | 发起一次结算并返回相同业务回执 |
| 完成后重交原审批 | 提交同一命令，返回原回执，累计一次工具调用 | 再次载入原待审批快照，累计两次工具调用 |
| 拒绝后恢复 | 显式启用拒绝反馈，主 Agent 汇总账务拒绝，业务工具零调用 | 应用传入相同拒绝消息，主 Agent 汇总账务拒绝，业务工具零调用 |
| 参数类型错误／缺少订单号 | 错误参数在专家运行前被拒绝，缺少订单号时直接向用户澄清 | 同左 |

批准用例的两端各产生一笔业务变更。台账以同一业务键去重，另行统计工具调用。OpenAI SDK 重交用例特意使用未推进的原快照，应用未配置快照版本控制或消费登记。两端在汇总时的模型工具选择范围不同，RELF 为最后一轮保留直接回答步骤，SDK 仍提供两个专家工具。固定脚本均根据已采纳的专家结果作答。两端的专家输入均通过校验，只包含订单号和该专家自己的工具记录。

单独探针对 `billing` 启用 `as_tool(needs_approval=True)`。首次等待时账务模型调用数为零。新进程批准后，账务模型开始执行，并进入后续 `release_order` 审批。三次探针在两个审批点均保持零业务写入。该次评测使用的 RELF wheel 在参数校验后就创建专家子 Run，审批位于其内部的业务工具。后续开发源码已有[专家启动前审批](orchestration.md#在专家启动前审批)。[OpenAI Agents SDK 专家审批](https://openai.github.io/openai-agents-python/tools/#approval-gates-for-tool-agents)

试跑保留了两个 RELF 续跑超时。评测脚本把工具协议包装过的库存 JSON 文本当作对象比较，导致模型夹具报错。修正评测脚本后，原产品 wheel 与 60 秒子进程限时下单轮 **8/8** 配对和 **1/1** 独立探针通过，随后完成上述三轮。邻近源码及隔离安装回归各 **15 项通过、2 项 Temporal 用例未纳入本轮**。本对照的范围是本地确定性任务。真实模型决定是否委派的质量、跨 Worker 运行及外部开发者接入成本单独验收。

## 复现

从仓库根目录运行，选择包含运行树增量的 RELF wheel。依赖准备完毕后可离线重复。

```sh
python -m venv dist/agent-tool-comparison-venv
. dist/agent-tool-comparison-venv/bin/activate
python -m pip install /absolute/path/to/relf_agent.whl \
  -r evals/handoff_comparison/requirements.txt "openai==3.61.0"
python -m evals.agent_tool_comparison --repetitions 3 --output dist/agent-tool-comparison-run
```

每个用例保存独立进程输出、实际模型调用记录、业务台账和用到的原审批快照。`summary.json` 记录输入文件哈希、安装版本和业务结果。使用新输出目录可保留前一次的记录。

## 专家与业务的两层审批

`0.1.0a8+nodesessiondiag.42` 加入了 `SpecialistApproval`。本次复用上面的订单、模型脚本和业务台账，账务专家启动以及 `release_order` 分别有独立的审批点。RELF 通过原 Action 和命令回执恢复。OpenAI Agents SDK 0.26.1 通过 `as_tool(needs_approval=True)` 和业务工具的 `needs_approval=True` 创建两层审批，应用在不同进程恢复原 `RunState`。前置拒绝在两边映射为相同的业务状态。[RELF 接入](orchestration.md#在专家启动前审批) · [OpenAI Agents SDK 审批](https://openai.github.io/openai-agents-python/tools/#approval-gates-for-tool-agents)

| 场景 | 两端核对结果 |
| --- | --- |
| 专家和业务均批准 | 初次暂停时账务模型未调用。跨进程批准后显示账务进度，在写入前再次暂停。处理业务批准后返回同一业务回执 |
| 拒绝专家启动 | 主管反馈拒绝，账务模型和业务工具均零调用 |
| 拒绝业务写入 | 账务专家已启动并处理拒绝反馈，业务工具零调用 |

使用已保存的原审批命令或旧快照再执行一次。RELF 前置审批重交返回同一回执，保留待处理的原写入审批。OpenAI Agents SDK 重新加载未推进的前置快照时，账务模型重新生成了写入提案。RELF 在结算后重交原批准，累计一次写工具调用。SDK 从原待写入快照恢复，累计两次。共同台账按业务键去重，两端各一笔业务变更。SDK 测试应用直接恢复快照，应用侧版本控制或消费登记可另行比较。[SDK 快照恢复指南](https://openai.github.io/openai-agents-python/human_in_the_loop/#recovering-after-a-crash)

三个场景在两端各重复三次，共 **18/18 项**通过。逐一核对 **60 个独立进程**、原待审批快照哈希、专家实际输入和业务台账。初次试跑有一条 RELF 前置拒绝超时，原因是评测夹具用含空格的 JSON 文本与运行时紧凑 JSON 比较，修正为结构化比较后通过。原对照的评测输入和报告已保留。同一新 wheel 另通过原配置的 8 项配对用例与 1 项独立探针。结论范围为 Local、正常结束进程后的续接和确定性模型脚本。[本轮报告](../evals/results/relf-openai-agents-specialist-approval-20261202.json)

使用包含 `SpecialistApproval` 的 RELF wheel，其他依赖及安装方式与上面相同。

```sh
python -m evals.specialist_approval_comparison \
  --repetitions 3 --output dist/specialist-approval-comparison-run
```

每个用例分别保留专家和业务的原待审批快照。报告记录实际安装包的 SHA-256、两端各阶段的模型调用和写入次数。

## 专家写入提交后的进程中断

使用同一订单、原审批和 SQLite 业务台账。批准后，工具先提交业务交易，
再用退出码 73 结束进程。此时框架尚未收到工具回执。每次恢复及重交都由
新进程读取同一份原快照。

| 路径 | 恢复方式 |
| --- | --- |
| RELF 原 Action | 使用可核验写工具查询原业务回执。首次查询暂不可见，根 Run 按原引用停在待核验子任务，Runtime 可关闭。回执可见后按原批准继续，随后重复提交原批准 |
| OpenAI Agents SDK 原快照重放 | 应用读取原 `RunState`，重交原批准，工具提交相同的业务键，台账按该键去重 |
| OpenAI Agents SDK 原快照与应用侧查询 | 同样读取原 `RunState`，由工具入口先查业务回执，查到后直接返回原回执 |

```sh
python -m evals.agent_tool_comparison --commit-crash \
  --repetitions 3 --output dist/agent-tools-commit-crash
```

报告分开记录实际写请求、回执查询、工具入口调用、模型轮次和业务变更。
RELF 用例还核对审批回执、原子 Run、动作摘要、效果键和待核验期间保留的
额度。三条路径都依赖同一业务键及台账，评测覆盖固定离线任务和 Local 存储。
不带 `--commit-crash` 时运行原矩阵用例。
