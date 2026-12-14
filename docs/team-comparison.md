# RELF 与 AutoGen 的多 Agent 协作对照

本地评测用同一套离线规则模拟角色和选人模型，分别接入 RELF 的 Local Team 与 AutoGen 0.7.5 的 AgentChat。各角色从框架实际传入的对话中读取任务和前序结果。评分核对实际选人、每轮可见的结果、最终输出，以及恢复后有没有重复执行已完成的成员。

| 用例 | 预期业务行为 | 恢复检查 |
| --- | --- | --- |
| 固定轮转审阅 | 起草、发现缺证、修订、批准 | 首稿完成后由新进程继续，首稿只生成一次 |
| 模型选人审阅 | 用相同规则选择候选，完成同样四轮 | 首稿完成后由新进程继续，审阅、修订和批准各出现一次 |
| 模型选人澄清 | 缺少目标时选择澄清成员，返回待补字段并停止 | 核对起草和审阅成员没有被调用 |

两个框架都在首稿已完成时退出第一个进程。RELF 让首轮审阅成员停在只读工具审批，重开原 SQLite、挂接原 Run 并批准所属子 Run 的 Action。重复批准应返回原回执，只读工具应调用一次。AutoGen 以 `max_turns=1` 在首稿后结束本次调用，通过 `save_state` 导出 Team 和成员状态，新进程用 `load_state` 载入，然后调用 `team.run()` 继续原会话。两种方式有相同的业务轮次边界，各自验证已配置的恢复机制。[AutoGen 的 Team 状态保存](https://microsoft.github.io/autogen/stable/user-guide/agentchat-user-guide/tutorial/state.html)

在模型选人用例中，两端都提供三个候选成员并排除上一位发言者。AutoGen 使用 `FunctionalTermination` 检查终止结果，RELF 使用受管理选人成员的 `finish`。因此在审阅及澄清场景，RELF 各有一次额外的停止决策。调用数只反映本次配置。[AutoGen SelectorGroupChat](https://microsoft.github.io/autogen/stable/user-guide/agentchat-user-guide/selector-group-chat.html)、[FunctionalTermination](https://microsoft.github.io/autogen/stable/reference/python/autogen_agentchat.conditions.html#autogen_agentchat.conditions.FunctionalTermination)

## 复现

在仓库根目录，用独立虚拟环境安装含 `RoundRobinTeam` 与 `ModelSelectorTeam` 的待测 RELF wheel，再安装评测依赖。依赖安装后执行过程无需模型端点和密钥。

```sh
python -m venv dist/team-comparison-venv
. dist/team-comparison-venv/bin/activate
python -m pip install /absolute/path/to/relf_agent.whl \
  -r evals/team_comparison/requirements.txt
python -m evals.team_comparison --repetitions 3 --output dist/team-comparison-run
```

输出路径使用新目录。每个用例保存子进程输出、状态快照和逐轮调用记录，`summary.json` 汇总验收结果及夹具输入哈希。Local 与 Temporal 的原生 Team 配置见[编排指南](orchestration.md)。

## 实测结果

在 macOS ARM64、Python 3.12.7 的隔离环境中，安装 RELF 私有诊断 wheel `0.1.0a8+unified.20261201.1.modelselectorr2diag`、AutoGen AgentChat 与 Core 0.7.5。三个场景各重复三次，两个框架各通过 9 项，共 **18/18**。逐一复核了 30 个子进程的输出、两种状态快照和实际轮次。RELF 的六次批准均使用原 Action，重复批准返回原回执，每个用例的只读工具只调用一次。[评测报告](../evals/results/relf-autogen-team-comparison-20261201.json)、[AutoGen AgentChat 0.7.5](https://pypi.org/project/autogen-agentchat/0.7.5/)

Team 相邻源码回归为 42 通过、5 项因未配置真实 Temporal 而跳过。两批原有冻结候选及此前 RELF／LangGraph 对照的夹具哈希均一致。

## 验收范围

覆盖正常退出后的冷启动恢复、候选成员约束和预先确定的团队协作流程。非预期进程崩溃、Temporal 分布式恢复、实际模型选人质量、审批能力横向比较及外部开发者接入仍需各自的验收。AutoGen 的本次状态导出发生在首轮正常结束之后。
