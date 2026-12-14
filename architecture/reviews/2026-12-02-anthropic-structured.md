# Claude Messages 原生输出 Schema

`AnthropicProvider` 接受显式对象 Schema，兼容 SDK 和
`providers.<name>.config.output_schema`。Schema 作为原 Provider 配置的一部分
进入 Release。原生请求采用 Messages `output_config.format`，普通及 SSE
响应仅在完整最终输出时执行 JSON 和 Schema 校验。工具提案沿原 Model Action
进入工具参数校验和审批；业务结果继续按 `AgentSpec.output_schema` 采纳。
[接入文档](../../docs/model-adapters.md#claude-原生结构化输出) · [Claude 协议](https://platform.claude.com/docs/en/build-with-claude/structured-outputs)

| 验证 | 结果 |
| --- | --- |
| 源码、隔离 wheel | 同一组 163 项通过，零失败和跳过；Temporal Server 1.32.0、Python SDK 1.37.0 |
| SDK 和 Profile | 发送原 Schema，支持可选属性和本地引用；无效引用在创建数据库前拒绝；默认请求与身份保持原形 |
| 普通与 SSE | 校验完整 JSON，拒绝重复键、错误类型、截断及拒绝；原工具提案保留原 ID |
| Local SQLite 重开与 Temporal Worker 替换 | 原工具只执行一次，重复审批取回原回执，最终对象符合 Schema |
| 同一批 History | 新 Schema Run 一份及无该配置的三份原 History 在 SDK 1.35.0、1.37.0 均回放通过 |
| 隔离 CLI 与 TOML | 两个独立进程使用同一提交 ID，复用同一 Run 和结构化结果；本机服务只收到一次真实 HTTP 请求 |

隔离诊断 wheel 版本为 `0.1.0a8+unified.20261201.1.claudeschemadiag`，SHA-256 为
`06080bbdc98f685828a99b45ff6d3573ff4ee87eed147209061ee890146062ff`。
514 份 Python 产品文件与源码逐字节一致。两批共八份原制品通过摘要校验。
修复前的 15 项回归失败已保留。额外 CLI 夹具首轮误调用
`AgentSpec.to_dict()`，改用 dataclass 序列化后通过。模型响应来自本机协议
夹具；厂商账户、型号和实际任务质量是独立验收项。
