# 结构化输出对照

使用同一个离线库存任务，比较 RELF Local、LangChain 的 `ToolStrategy` 和 OpenAI Agents SDK 的 `output_type`。三端通过各自的 Chat Completions 客户端向同一夹具发请求。夹具检查请求实际声明的 Schema、工具调用 ID 和工具结果。成功必须返回整数 `{"count": 2}`，类型错误固定为 `{"count": false}`。有工具的场景会调用同一个只读 `lookup`，并从工具结果构造最终答复。[LangChain ToolStrategy](https://docs.langchain.com/oss/python/langchain/structured-output#tool-calling-strategy) · [OpenAI Agents SDK output_type](https://openai.github.io/openai-agents-python/agents/#output-types)

RELF 通过 `max_corrections=1` 选择一次纠正。LangChain 通过 `handle_errors=True` 接收校验反馈，并另外配置 `ModelCallLimitMiddleware`，把本次运行的模型调用限制为两次，有工具时限制为三次。OpenAI Agents SDK 使用 `OpenAIChatCompletionsModel` 发原生 JSON Schema 请求，并使用标准 `Runner.run` 处理返回值。三个适配器的 HTTP 自动重试均关闭。

## 实测结果

隔离环境为 macOS ARM64、Python 3.12.7，安装 RELF `0.1.0a8+unified.20261201.1.toolcorrectiondiag.1` 诊断 wheel、LangChain 1.5.2／LangGraph 1.2.24 和 OpenAI Agents SDK 0.26.1。六个场景各重复三次，三端共 **54/54** 项行为断言通过，其中 **6 项**复现 RELF 的已知缺口。表中的调用数为物理模型请求数。每次运行都有独立状态；RELF 重开 SQLite 后核验原 Run 和预算，观察过程没有额外模型请求。[逐次结果与输入哈希](../evals/results/relf-langchain-openai-structured-output-20261202.json)

| 场景 | RELF | LangChain | OpenAI Agents SDK |
| --- | --- | --- | --- |
| 合法结构化结果 | 成功，1 次 | 成功，1 次 | 成功，1 次 |
| 严格模式收到错误类型 | 等待核验，1 次 | 校验异常，1 次 | 模型行为异常，1 次 |
| 收到错误类型后纠正 | 成功，2 次 | 成功，2 次 | 模型行为异常，1 次 |
| 读取库存后提交合法结果 | 成功，2 次 | 成功，2 次 | 成功，2 次 |
| 读取库存后纠正结果 | 成功，3 次 | 成功，3 次 | 模型行为异常，2 次 |
| 纠正后仍不符合 Schema | 等待核验，2 次 | 模型调用达到上限，2 次 | 模型行为异常，1 次 |

涉及库存查询的各项均恰好执行一次 `lookup`。两套函数式纠正均把反馈关联到原错误的工具调用 ID。RELF 的纠正请求仅暴露结果函数，三次物理模型请求在该库存场景中对应两个持久 Model Action 和一个 Tool Action。LangChain 在该配置的纠正请求仍提供库存工具，夹具返回修正后的结果。

### 原 RELF 候选的失败行为

严格模式收到完整但非法的结果，或纠正耗尽时，包装器抛出 `provider_error`。原 Local 引擎把派发后的异常记录为 `outcome_unknown`，Run 进入 `waiting_reconciliation` 并保留 1 个执行额度。重开 SQLite 后仍保留这一状态。

### 修复后的复验

在新诊断包中，历史报告的 6 项等待状态均变为确定失败。原 Model Action 记录 Schema 拒绝及已知用量，尝试完成并结算一个执行额度。其余 48 项结果和三端实际请求一致。Local 与 Temporal 的传输超时仍保留未知尝试。相同六份 History 已通过双 SDK 回放。[修复与验收记录](../architecture/reviews/2026-12-02-structured-output-rejection.md)

## 复现

从包含当前脚本的仓库根目录运行，使用包含 Schema 拒绝修复的 RELF wheel。默认要求完整但非法的响应生成已结算的拒绝回执。依赖安装完成后，模型请求完全由进程内的 HTTP 模拟传输处理。

```sh
python3.12 -m venv .venv-structured-output
. .venv-structured-output/bin/activate
python -m pip install /absolute/path/to/relf_agent.whl \
  -r evals/structured_output_comparison/requirements.txt
python -m evals.structured_output_comparison \
  --repetitions 3 --output /tmp/structured-output-comparison.json
```

复现原候选时，安装 `0.1.0a8+unified.20261201.1.toolcorrectiondiag.1`，
核对 SHA-256 `590cb695252523d58724e9048b874a02e15da7d7a9adba6848e15ead38e6ceba`，
并传入 `--relf-rejection legacy-unknown`。报告保存选定的预期模式。
输出路径应指向新文件。此对照测量固定输入下的 Schema 校验、纠正与工具调用行为。
真实模型的纠正成功率、耗时和费用仍待单独验证。

第四版对齐诊断包以默认模式通过 54 项。六项拒绝均保留原回执、完成
尝试并释放占用。纠正耗尽的回执包含两次响应的合计用量和一次纠正记录。
原候选以历史模式也通过 54 项，其中六项保留原未确定状态。
[同包复验](../architecture/reviews/2026-12-03-integrated-alignment.md#第四版候选的参考任务与对照)
