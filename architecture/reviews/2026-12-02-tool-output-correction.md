# 有界结构化输出纠正

`ToolStructuredModelProvider.with_correction()` 与 Profile 的
`max_corrections` 显式选择一至三次纠正。收到单个完整却不符合 Schema
的结果函数回复后，策略将校验反馈与原函数调用 ID 配对。纠正回合只提供
结果提交函数，拒绝业务工具混合决定。已收到回复后，纠正预检或传输拒绝
都结束当前调用，避免外层主备重新发送最初的模型请求。
[配置与范围](../../docs/model-adapters.md#纠正不匹配-schema-的结果) · [相关对照](https://docs.langchain.com/oss/python/langchain/structured-output#handle-errors)

Local 和 Temporal 使用原模型准入检查确认下一次发送。成功结果作为一次
原 Model Action 的回执持久化，注明纠正次数，并合计所有已知 token。
额外的物理调用仍属于该 Action。其间的反馈保留在本次模型调用内。

| 验证 | 结果 |
| --- | --- |
| 源码与隔离 wheel | 同组 242 项通过，零失败和跳过；本机 Temporal Server 1.32.0、SDK 1.37.0 |
| 反馈与限制 | 原 ID 复用、单次有效纠正、达到上限、混合业务工具、流清理及已知用量累加通过 |
| 主备边界 | 纠正预检和后续 HTTP 429 均保持原失败，备选未接收初始请求 |
| 真实 Temporal | 准入通过才发送第二个请求；已取消时只观察到首次请求；重复取消复用原回执 |
| 同份 History | 纠正、取消和原单次结果三份 History 在 SDK 1.35.0 和 1.37.0 均通过 |
| 安装 CLI 和 TOML | 两个独立进程复用原 Run；本机 HTTP 仅收到初始、纠正两笔请求，最终一个 Model Action |

最终诊断 wheel 是 `0.1.0a8+unified.20261201.1.toolcorrectiondiag.1`，SHA-256
为 `590cb695252523d58724e9048b874a02e15da7d7a9adba6848e15ead38e6ceba`。
515 份 Python 产品文件与源码一致。两批共八份原制品通过原摘要校验。
实现前五项缺少入口与后续一项晚期预检误切换
的失败均保留。模型响应由本机协议夹具提供。
