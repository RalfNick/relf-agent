# RELF 与 OpenAI Agents SDK 的类型化交接对照

两端共用同一个合成客服任务、确定性模型应答和 SQLite 业务台账。入口成员收到订单编号及仅供入口查看的备注。账务成员应只收到订单编号，并在执行结算前暂停等待审批。每个用例独立运行，评测直接检查账务成员每次模型调用的实际输入。审批恢复在新进程中完成。

| 用例 | 核对项 |
| --- | --- |
| 批准 | 重开后继续原审批并返回原业务回执。完成后再次提交同一 RELF 命令，或再次加载 OpenAI SDK 的原待审批快照，分别计数工具调用和实际业务变更 |
| 拒绝 | 继续原审批，在业务台账核对零调用、零变更 |
| 参数类型错误 | 接收方和工具均未调用 |
| 目标未授权 | 目标只在 RELF 成员表中注册，未列入入口路由。OpenAI SDK 只向入口注册账务 handoff。验证两端均未转移到目标或执行结算 |
| 缺少订单号 | 入口成员返回待补字段，账务成员未调用 |

RELF 使用 `HandoffTeam` 的路由、接收方 JSON Schema 和显式交接输入。审批由所属子 Run 持有，通过 SQLite 上的原 `RunRef`、Action ID 和命令回执恢复。OpenAI SDK 使用 `handoff(input_type=..., on_handoff=..., input_filter=...)`，显式过滤账务成员的模型输入。应用保存待审批 `RunState`，再加载并处理原 interruption。OpenAI SDK 的默认历史传递、过滤和快照信任要求见官方说明。[Handoffs](https://openai.github.io/openai-agents-python/handoffs/) · [Human-in-the-loop](https://openai.github.io/openai-agents-python/human_in_the_loop/)

## 复现

从仓库根目录运行，使用包含 `HandoffTeam` 的待测 RELF wheel。依赖安装完成后，评测不需要模型端点或密钥。

```sh
python -m venv dist/handoff-comparison-venv
. dist/handoff-comparison-venv/bin/activate
python -m pip install /absolute/path/to/relf_agent.whl \
  -r evals/handoff_comparison/requirements.txt
python -m evals.handoff_comparison --repetitions 3 --output dist/handoff-comparison-run
```

每个用例目录保存子进程的标准输出和错误输出、模型调用记录、SQLite 业务台账，以及需要时的原待审批快照。`summary.json` 记录确切版本、评测输入哈希、各框架状态和业务结果。

## 实测结果

macOS ARM64、Python 3.12.7，RELF 诊断 wheel `0.1.0a8+unified.20261201.1.sessionhandoffr2diag` 与 OpenAI Agents SDK 0.26.1。五个场景各重复三次，两端各通过 15 项，共 **30/30**。逐一复核 48 个子进程及业务台账。两端传给账务模型的业务输入均限定为订单编号和该成员自己的工具记录。[评测报告](../evals/results/relf-openai-agents-handoff-20261201.json) · [OpenAI Agents SDK 0.26.1](https://pypi.org/project/openai-agents/0.26.1/)

| 行为 | RELF | OpenAI Agents SDK |
| --- | --- | --- |
| 冷启动后批准 | 执行工具一次并返回业务回执 | 执行工具一次并返回同一业务回执 |
| 再次处理旧批准 | 同一命令返回原回执，累计一次工具调用 | 再载入原待审批快照，累计两次工具调用 |
| 拒绝 | 账务子 Run 以 `approval_rejected` 失败，父 Run 报 `child_run_failed`，零工具调用 | 指定拒绝消息进入账务成员上下文，随后生成拒绝答复，零工具调用 |
| 参数错误、目标未授权、输入缺失 | 错误输入和目标在派发前拦截，缺字段时入口返回澄清 | 参数验证或已注册 handoff 检查拦截，缺字段时入口返回澄清 |

批准分支的两端最终都只有一笔业务变更。台账使用固定业务键去重，因此可单独辨别第二次工具尝试。OpenAI SDK 重放用例特意再次加载**未推进**的旧快照，应用未添加快照版本控制或消费记录。另做默认历史传递校准，关闭过滤器后，账务成员实际看到了入口备注。校准首轮误将 handoff 自身输出计作业务工具输出，修正后核对零业务工具调用。[RunState 文档](https://openai.github.io/openai-agents-python/ref/run_state/)

RELF 邻近源码回归 58 项通过，5 项因未配置真实 Temporal 跳过。此前 RELF／LangGraph 与 RELF／AutoGen 夹具及两批原统一候选的哈希复核一致。本轮证据覆盖本地确定性任务，真实模型选择交接的质量、执行过程中崩溃、跨宿主分布式运行和生产接入成本仍待验证。

后续版本为 RELF 新增了工具级的[审批拒绝反馈](managed-tools.md#审批拒绝后的模型反馈)。上表记录的是原评测版本及其默认审批行为。
