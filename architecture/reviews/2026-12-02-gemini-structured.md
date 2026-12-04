# Gemini 与跨模型结构化输出

Gemini 文本和函数适配器均可配置 `output_schema`，通过 GenerateContent
原生字段发送 Schema，普通响应和 SSE 在收到完整决定后校验。Gemini 与
Claude 共用固定 Schema 与 JSON 校验逻辑。Gemini 函数适配器保存原函数
签名、ID 和响应 Part，审批继续走原 Action。新旧配置的 Provider 身份按
原 Run 固定。[SDK／Profile 用法](../../docs/model-adapters.md#gemini-原生结构化输出)

| 验证 | 结果 |
| --- | --- |
| 源码、隔离 wheel | 同组 309 项分别通过，零失败和跳过；使用本机 Temporal 1.32.0／SDK 1.37.0 |
| 模型协议和流 | 覆盖两个 Gemini 适配器的普通响应和 SSE、对象和数组、原独立结束帧、重复键及非法数字拒绝 |
| SQLite 重开、Worker 替换 | 保持原 Schema、函数签名和函数结果 ID；重复审批复用回执，工具只执行一次 |
| 同一份 History | 一份 Gemini、一份 Claude 和三份未启用此配置的既有 History 在 SDK 1.35.0 和 1.37.0 均通过 |
| 隔离 CLI 跨模型对照 | 一份业务 Schema 和 Agent 声明，三个 TOML Profile 分别请求 OpenAI Responses、Claude Messages、Gemini GenerateContent；六个独立 CLI 进程共发三次本机 HTTP，每种配置复用原 Run，三个结果相同 |

隔离诊断 wheel 为 `0.1.0a8+unified.20261201.1.geminischemadiag`，SHA-256 为
`a22a41274dd81c13eb9eec85048a77ebee85856466e551eafeff13e46cb41a0c`。
514 份 Python 产品文件与源码逐字节一致，两批八份原制品通过原校验。
实现前的 31 项失败、Profile 夹具参数错误和隔离首轮两项子进程缺少
`pytest` 的失败均保留。补齐测试环境后使用同一 wheel 整组复验。
模型响应来自协议夹具，验收范围是配置、输出采纳及原执行恢复。
