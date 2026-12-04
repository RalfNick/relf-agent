# RELF 与 LangGraph 的本地审批恢复对照

评测使用同一个合成订单和 SQLite 业务台账。工作流仅在审批通过后调用 `release`，每次写请求必须携带原操作 ID 和原参数。台账分别保存写入尝试、回执查询和实际业务回执，因此可以辨别一次业务变更与多次写请求。每个用例使用独立的运行库和业务库。

## 对照配置

| 配置 | 审批 | 业务提交后的恢复 |
| --- | --- | --- |
| RELF | 原 Action 摘要和持久命令回执 | 受管理节点在结果未知时查业务回执 |
| LangGraph 回放 | `interrupt`、SQLite 同步 checkpoint、应用层审批摘要和命令校验 | 恢复原 thread 的待执行节点，使用同一个幂等操作 ID |
| LangGraph 回执查询 | 同一张图和审批校验 | 写节点先查业务回执，已有回执时直接采用 |

两种 LangGraph 配置使用相同的 `StateGraph`、`SqliteSaver` 和 `durability="sync"`。应用将审批命令放入图状态，实现重复命令校验。查询配置验证同一图可通过应用代码采用原业务回执。[LangGraph Interrupts](https://docs.langchain.com/oss/python/langgraph/interrupts)、[故障恢复与幂等](https://docs.langchain.com/oss/python/langgraph/fault-tolerance#retry-boundaries-and-idempotency)、[SQLite Checkpointer](https://github.com/langchain-ai/langgraph/tree/main/libs/checkpoint-sqlite)

每个用例先启动一次独立进程等待审批，之后重开原运行库并校验审批标识和摘要。随后提交错误摘要，核对业务台账还未出现调用。每个配置执行以下三种用例。

- 批准。业务提交一次，重复原审批命令后状态、回执和台账一致。
- 拒绝。业务台账零调用，重复命令返回原回执。
- 提交后进程退出。在 SQLite 业务事务已提交、框架还没收到结果的窗口调用 `os._exit(73)`。下一进程先核验原业务回执存在且工作流仍待恢复，再用原命令继续。恢复后返回原回执，重复命令保持同一终态。

评测断言针对可核验结果、原引用和实际业务变更数。写入尝试和回执查询次数按实测记录。两个框架都使用同一个幂等业务端口。这个范围覆盖固定本地执行场景，真实模型选择、端到端任务质量、生产部署和性能另行验收。

## 复现

在仓库根目录或包含 `evals/recovery_comparison/` 的源码包解压目录运行。
使用独立虚拟环境，安装同一快照的 RELF wheel 和固定版本的 LangGraph 组件。

```sh
python -m venv dist/recovery-venv
. dist/recovery-venv/bin/activate
python -m pip install /absolute/path/to/relf_agent.whl \
  -r evals/recovery_comparison/requirements.txt
python -m evals.recovery_comparison --repetitions 3 --output dist/recovery-assessment
```

结果目录应为新路径。`report.json` 汇总版本、断言结果和调用次数，各用例目录保留独立进程的输入、返回、退出码和 SQLite 台账。`--adapter relf` 可只运行本地 RELF 的三个用例。评测期间无需模型账号。

## 实测结果

环境为 Python 3.12.7、SQLite 3.53.3。使用 RELF 本地诊断包 `0.1.0a8+unified.20261201.1.modelselectorr2diag`、LangGraph 1.2.24 和 SQLite Checkpointer 3.1.3。[LangGraph 版本](https://pypi.org/project/langgraph/1.2.24/)、[SQLite Checkpointer 版本](https://pypi.org/project/langgraph-checkpoint-sqlite/3.1.3/)

三种配置、三个用例各重复三次，共 **27/27 通过**。独立核对了 27 份业务台账和步骤日志。RELF 相邻的异步节点、取消和恢复测试另有 43 项通过。初始 RELF 对照夹具从错误位置导入校验异常，导致三个用例在处理错误摘要时提前退出。纠正导入后保留原诊断，正式矩阵通过。[机器可读结果和制品校验值](../evals/results/relf-langgraph-recovery-20261201.json)

业务事务提交后退出的用例按业务台账观测到以下调用数。

| 配置 | 写入请求 | 回执查询 | 业务变更 |
| --- | ---: | ---: | ---: |
| RELF | 1 | 1 | 1 |
| LangGraph 回放 | 2 | 0 | 1 |
| LangGraph 回执查询 | 1 | 2 | 1 |

正常批准时三种配置各产生一次写入请求，查询配置提前查了一次回执。拒绝和错误审批摘要未触发业务调用。三种配置均能在后续进程重复使用原审批命令和原结果。请求次数体现本次采纳的恢复策略及业务接口，包括应用层的回执查询实现。

## 静态图检查点分支

使用同一张合成订单图。上游读取一次确认凭据，下游经人工审批才记录业务写入。
源 Run 完成后，从上游节点的检查点创建分支，为下游提供另一组输入。每个步骤均
在新进程重开对应 SQLite 执行库。校验分支运行前无额外读取或写入，源审批无法
用于分支，重复分支审批保留同一回执，源结果可按原身份取回。拒绝分支时保留源
业务效果。

RELF 使用原 `fork_from_checkpoint` 与 Action 回执。LangGraph 使用
`SqliteSaver`、同步持久化及 `update_state`，对应用层保存的批准请求做校验。
对照重复调用各自的原生分支入口。LangGraph 路径的历史结果按原 checkpoint
配置读取，应用可另行提供分支请求去重。[LangGraph Time Travel](https://docs.langchain.com/oss/python/langgraph/use-time-travel)

在含有新版评测脚本的仓库根目录运行，使用上文固定的 LangGraph 依赖及待测
RELF wheel。输出路径须为新目录。

```sh
python -m evals.checkpoint_fork_comparison --repetitions 3 --output dist/checkpoint-assessment
```

第五版 RELF 诊断包与 LangGraph 1.2.24／SQLite Checkpointer 3.1.3 各运行六项，
共 **12/12 通过**。两边每项均只读取上游一次。批准分支时源与分支各写一次，
拒绝分支时只保留源写入。两边的分支审批均能在重开后继续，且拒绝源审批。

重复分支请求时，RELF 的相同命令返回原分支；LangGraph 再次调用
`update_state` 产生新 checkpoint。本轮两边都只对第一次创建的分支提交审批。
LangGraph 对照用应用代码校验审批，保留其原生 checkpoint 分支语义。
[LangGraph Time Travel](https://docs.langchain.com/oss/python/langgraph/use-time-travel)

[同一候选的检查点验收](../architecture/reviews/2026-12-03-integrated-alignment.md#检查点分支的双框架对照)

## AgentScope SDK 的同场景对照

AgentScope 使用 `Agent.reply_stream()` 产生原生审批事件，使用
`UserConfirmResultEvent` 继续原对话。评测应用保存原 `AgentState`、
待审批事件、审批命令和最终答复。批准后直接恢复与先查业务回执的两种配置
共用该流程。RELF 继续使用原受管理节点及其效果核验接口。
[AgentScope 人工审批](https://agentscope.io/blog/agentscope-faq/#q11-can-a-person-approve-tool-calls-or-interrupt-an-agent)

对照使用同一合成订单、幂等业务台账及进程退出窗口。RELF 由静态图调用受管理节点，
AgentScope 由固定模型响应提交同一工具参数。场景覆盖原生 SDK 的审批接入和
恢复，不同配置的查询次数包含各自应用层的回执策略。AgentScope Service
部署、真实模型任务质量和并发控制单独验收。

从仓库根目录，在新环境安装待测 RELF wheel 和固定的 AgentScope 源码后运行。
评测所用 AgentScope 源码为本地干净快照
`48c4b9ce0f9a3f86e5c3385d43cd2220245eef10`，实际加载的 SDK 版本为
`2.0.10dev`。

```sh
python -m evals.recovery_comparison \
  --adapter relf --adapter agentscope-replay --adapter agentscope-lookup \
  --repetitions 3 --output dist/agentscope-recovery-assessment
```

原命令默认仍运行 LangGraph 对照。两种 AgentScope 策略通过可选参数选择，
结果报告包含所加载的代码版本、业务调用计数和评测脚本摘要。三种配置
共通过 **27/27 项**。业务提交后退出时，三种配置均完成同一次业务变更。
RELF 和 AgentScope 的先查回执路径各发出一次写请求，直接重放发出两次。
[验收记录](../architecture/reviews/2026-12-03-agentscope-recovery-comparison.md)

## 无去重和查询接口的写入

第二组评测使用只写的订单端口，每次调用新增一条业务记录。RELF 使用原 `unqueryable_write` 和 `reconcile`。LangGraph 应用在独立节点同步保存写入意图，并在首次运行进程内签发一次性派发许可。进程退出后，受保护的写节点通过 `interrupt` 等待确认。两个工作流都接受评测操作者在业务台账中核实的回执，框架侧只装配写入端口。[LangGraph 对缺失回执的处理建议](https://docs.langchain.com/oss/python/langgraph/fault-tolerance#treat-a-missing-acknowledgement-as-unknown)

两种配置均在审批和派发意图已保存之后注入进程退出。一个窗口位于第一次业务写入前，另一个窗口位于提交后、结果返回前。恢复进程核对原 Run／thread 和动作身份。连续两次重开都显示 `waiting_reconciliation`，同时检查业务写入次数和结果。在已提交用例中，从独立台账读取回执，再向原动作提交人工确认，并检查以下情况。

- 错误的动作 ID 被拒绝，原动作保持待核验。
- 人工确认使原 Run／thread 完成，重提原命令返回同一确认回执。
- 使用同一命令 ID 提交不同回执被拒绝，原结果保持可读。

| 故障窗口 | 退出时业务记录 | 两次恢复后的状态 | 最终结果 |
| --- | ---: | --- | --- |
| 进入写入步骤后、业务提交前 | 0 | 待核验 | 保持待核验，业务记录 0 |
| 业务提交后、回执返回前 | 1 | 待核验 | 采纳人工确认的原回执，业务记录 1 |

两个适配器和两个故障窗口各重复三次，共 **12/12 通过**，逐项独立核对步骤日志和台账。另用同一业务端口连续提交两次相同请求，得到两个不同回执，确认台账可检出重复写入。RELF 相邻的恢复及 Schema 测试另有 14 项通过。[机器可读结果](../evals/results/relf-langgraph-unknown-effects-20261201.json)

沿用上面的独立安装环境，从仓库根目录执行以下命令。两个适配器都按单个原线程、串行控制验证，生产环境的多进程并发和权限边界需要独立验收。

```sh
python -m evals.unknown_effect_comparison --repetitions 3 --output dist/unknown-effect-assessment
```

## 本地写入补偿与跨进程核验

两边执行相同的订单流程。先批准并写入预留，随后让业务核验确定失败，最后独立审批
释放预留。预留和释放共用一个 SQLite 业务夹具。每次写入追加一条新记录，即使调用
再次使用相同效果键。对照程序有独立的只读账本视图，人工核验从该视图取得原回执。

RELF 使用 Local Dynamic DAG 的 `on_failure_of`、`compensates`、`$effect`、
原 Tool Action 审批和手工核验。LangGraph 使用 `StateGraph.error_handler`、
`interrupt` 及 `SqliteSaver` 的同步检查点，应用负责审批摘要、命令回执和一次性
派发许可。两边的核验入口都检查实际业务回执，再交给各自的执行状态。
[LangGraph 错误处理](https://docs.langchain.com/oss/python/langgraph/fault-tolerance#error-handling) ·
[LangGraph 持久化与副作用](https://docs.langchain.com/oss/python/langgraph/fault-tolerance#retry-boundaries-and-idempotency)

每次控制调用都启动新的进程。故障注入发生在业务写入前或事务提交之后、回执返回之前，
使用退出码 73。程序记录实际进程 PID、命令数据、标准输出和错误输出。发出核验之前，
两次恢复均核对原 Action 与账本。错误摘要、错误 Action、错误回执及重复控制命令
也在运行中检查。

依赖固定方式同上。安装含动态 DAG 补偿的 RELF wheel 与
`evals/recovery_comparison/requirements.txt` 后，在仓库根目录运行。

```sh
python -m evals.compensation_comparison --repetitions 3 --output dist/compensation-comparison-run
```

首轮对照保留 5/10 结果。RELF 父 Run 的已提交暂停状态短暂滞后于子命令的受理，
两次读取间可能出现待批状态与空的待处理项。适配器随后以实际控制目标或终态作为
比较边界，定向复验 5/5 通过。

后续对齐源码提供 `AgentRun.wait_for_control()`，应用可以从同一结果取得原控制目标
与 Run 状态观察。下方对照保留原适配器和测试结果。[SDK 等待与重连](agent-api.md#wait-controls-and-reconnect)

### 补偿实测结果

两种配置的五个场景各重复三次，共 **30/30 通过**。独立复核了 330 份进程记录、
18 次故障退出和 30 份业务账本，两边 15 对结果一致。重复提交原审批和核验均
复用原命令回执。校准用例用同一效果键连写两次，账本返回两个不同的回执。

| 业务场景 | 原账本证据与最终状态 |
| --- | --- |
| 正常补偿 | 一次预留、一次释放，流程完成 |
| 拒绝释放 | 一次预留、零次释放，流程记录拒绝 |
| 预留提交后退出 | 核验原预留后进入释放审批，最终一次预留、一次释放 |
| 释放写入前退出 | 两次重开均待核验，仍为一次预留、零次释放，缺少回执的确认被拒绝 |
| 释放提交后退出 | 核验原释放后完成，最终一次预留、一次释放 |

使用 RELF `0.1.0a8+unified.20261201.1.dagcompdiag` 与 LangGraph 1.2.24。
相邻隔离安装回归 24 项通过，9 项服务测试在离线阶段跳过。验收范围为固定本地
编排、审批、故障与核验。真实模型规划质量、生产部署和采用成本仍需独立验证。
[机器可读结果](../evals/results/relf-langgraph-compensation-20261202.json)
