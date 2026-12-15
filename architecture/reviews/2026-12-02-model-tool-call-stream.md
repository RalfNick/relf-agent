# 模型工具参数增量验收

Chat Completions 和 OpenAI Responses 的 SSE 可通过原 Provider 流产生 `ModelToolCallDelta`。独立 SDK 显式启用后直接消费，受管理执行通过 `StreamedModelProvider` 和 `StreamUpdatePolicy(include_tool_arguments=True)` 将同一片段送入原 Run 的事件游标。Local 使用原 SQLite 事件，Temporal 使用原 Workflow History。

工具调用序号在单次模型尝试中使用。事件包含参数、名称和调用标识的字符串片段，并作为非权威展示。原响应必须完整结束且通过协议检查，随后才可提出工具 Action 和审批。文本和参数共享限额。发生展示截断时，原模型流继续消费并校验。

这一增量覆盖对齐清单中的工具参数片段消费。LangChain 的同类事件为 `tool_call_chunk`。[LangChain Streaming](https://docs.langchain.com/oss/python/langchain/streaming)

## 验证

- 使用固定 HTTPX SSE 字节校验两个协议的直接调用，默认禁用时保留原文本及响应事件，显式开启时交付原参数片段并保留相同最终响应。
- 在阻塞第二个参数片段时，Local 和真实本机 Temporal 均可读取首个片段，状态仍在模型执行。取消观察后，原模型继续。
- SQLite 重开和 Temporal Worker 替换后从原游标续读，无重复片段。重复批准返回原回执，工具只收到一次最终参数。
- Chat 缺少结束标记和 Responses 最终参数与增量冲突的夹具均保留已有展示，模型尝试继续标记为未知，零工具派发。
- 不启用时策略的版本 1 JSON 保持一致。显式开启使用版本 2。包装器入口代码指纹随实现变化，旧绑定的在途 Run 需要匹配原制品继续。

源码和隔离安装均在本机 Temporal 1.32.0 上通过同一组 333 项测试，无跳过。同一组四份 History 在 SDK 1.35.0 和 1.37.0 均通过回放，含两个新参数增量 History 及原 wheel 的文本、工具进度 History。比对确认 516 个产品 Python 文件与最终 wheel 一致，原诊断 wheel 的 SHA-256 一致。

诊断 wheel 为 `relf_agent-0.1.0a8+unified.20261201.1.toolcalldeltadiag.1-py3-none-any.whl`，SHA-256 为 `b42ef15b121c9d9200bee27a99a625c54a0c2017cc36f9e1be5507e5e7607a47`。
[SDK 用法](../../docs/agent-stream-updates.md#观察模型工具参数)
