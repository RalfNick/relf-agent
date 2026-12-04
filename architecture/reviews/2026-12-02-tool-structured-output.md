# 函数式结构化输出

`ToolStructuredModelProvider` 在现有模型请求中登记一个仅用于提交
最终对象的函数。合法的独立提交经过 JSON Schema 校验后形成普通的
`ModelResponse.output`。应用可以只在 Provider 配置一次 Schema，Agent
接收对象。普通 ToolCall 原样交给 Local 或 Temporal 执行权威。
[SDK／Profile 接入](../../docs/model-adapters.md#用函数提交结构化结果)

业务工具与结果提交出现在同一决定中时，整条决定被拒绝。保留名称冲突在
发送前拒绝。流式模式在底层完整结束和关闭后交付最终决定。对象 Schema、
被包装 Provider 的配置及入口随发布身份固定。原有序主备、路由与重试
保留各自的传输和运行约束。

| 验证 | 结果 |
| --- | --- |
| 源码、隔离 wheel | 同组 231 项通过，零失败和跳过；本机 Temporal Server 1.32.0、SDK 1.37.0 |
| 协议 | 独立结果、SSE、错误类型、自由文本、重复提交工具和混合工具的行为通过 |
| 路由与主备 | 路由选中具备工具能力的模型，确认 429 后才切换备选；已返回的无效对象结束原调用 |
| SQLite 与 Temporal 恢复 | 原业务工具批准且执行一次，重复批准返回原回执；持久 Tool Action 仅包含实际业务工具 |
| 回放 | 此策略的一份 History 和原 Claude、Gemini 两份 History 在 SDK 1.35.0 和 1.37.0 双版通过 |
| 隔离 CLI | DeepSeek Chat 兼容协议回环，两个进程读取同一 TOML Schema、共一次 HTTP、零业务 Tool Action |

隔离诊断 wheel 为 `0.1.0a8+unified.20261201.1.toolstructurediag`，SHA-256 为
`00b24f118c1f0823105eb8b7ec705035caff6dd67abe250d1c7b09b3909c046b`。
515 份产品 Python 文件与源码逐字节一致，原两批八份制品通过原摘要校验。
六项实现前失败按原输出保留。模型使用本机协议夹具，真实模型遵循结果
提交指令的能力需要独立验收。
