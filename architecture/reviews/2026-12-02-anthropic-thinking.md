# Claude 自适应思考与签名续接

开发源码提供独立的 `AnthropicThinkingProvider` 和 Profile adapter
`anthropic-thinking`。它按原顺序保留 Claude 的 thinking、redacted thinking、
文本和客户端 tool_use 块。发送工具结果时，适配器校验原 Provider 配置、
可见决策摘要和未完成的工具组，再原样发送已保存的块。实际 Action 的默认参数
不影响回传给 Claude 的原始参数。文本增量只展示普通文本。
[配置指南](../../docs/model-adapters.md#claude-自适应思考和工具续接)
[Claude 签名续接契约](https://platform.claude.com/docs/en/build-with-claude/thinking#preserving-thinking-blocks)

采用自适应思考和 `display="omitted"`。对应签名和任何返回的思考块属于原持久
模型证据。调用方为有前缀校验的模型保留原 system、工具和消息前缀，并沿原 Run
版本恢复。原 Local／Temporal 权威继续采纳决策、审批、执行和保存效果回执。

## 验收

- 源码与隔离 wheel 各运行同组 427 项，零失败、零跳过。本机 Temporal 1.32.0
  与 Python SDK 1.37.0 的两次独立服务均结束。新增 14 项覆盖 JSON／SSE、
  截断或错误决策、重复结果、配置漂移、Profile／CLI、SQLite 重开和实际 Worker
  更换。执行记录验证原审批回执去重和业务工具只执行一次。
- 同一隔离 wheel 分别使用 Temporal SDK 1.35.0、1.37.0 回放同批 96 份
  History，其中 2 份来自本轮。逐份事件数和 SHA-256 一致。
- 隔离 wheel 为 `0.1.0a8+nodesessiondiag.30`，SHA-256 为
  `eb162e2cab8d64194df5c292210bfe10d63520782eb4173c1328fef313bd6b93`。
  归一化诊断版本号后，528 个产品文件与源码及安装目录逐字节匹配。依赖、
  CLI 和文档 TOML 接入检查通过。与 `.29` 核对的普通 Messages 配置身份和
  请求、普通 Temporal 发布、Coding Worker 和纯 History 指纹一致。
  原四份冻结制品摘要复核通过。

新增适配前的失败复现保存在 `dist/framework-anthropic-thinking-red.log`。
安装与回放证据在 `dist/framework-anthropic-thinking-final/`，
测试结果在 `dist/temporal-integration-20261126/framework-anthropic-thinking-{source,installed}/`。
模型侧使用离线 HTTP 夹具，线上型号组合和真实任务质量继续独立验收。
