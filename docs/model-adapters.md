# 模型适配、生成参数与流式结果

## 当前展示流边界：2026-11-10

开发源码 `3965925` 已可显式通过 `StreamedModelProvider` 与策略将模型文本、工具报告的 JSON 进度写入原持久事件，并由 `AgentRun.stream_updates()` 观察，见[统一增量流](agent-stream-updates.md)。SSE 接收完整响应、未采纳的展示片段与原响应／回执结束事实是不同边界，原 a8 与此前包不自动获得这些能力。

本文末段的持久流待办覆盖更完整的参数和推理增量。开发 SDK 已支持原生 Agent 的[图片输入](vision-inputs.md)，具体验收范围见该指南。线上型号兼容和任务质量单独验收。

内置 HTTP 模型适配器使用 httpx，无需厂商 SDK。先按下表选择协议，通过 SDK 或 Profile 明确配置模型、地址和凭据环境变量；Provider 只提出模型响应，不执行工具或隐藏重试。自定义 Python 工具接入见[SDK 指南](sdk-model-tools.md)。

协议回归、在线模型兼容和业务任务质量分别验收。下表表示适配器的实现范围，不代表所有线上型号均已验证；历史真实任务与当前未验收项见[实现清单](implementation-status.md)，兼容探针见[模型检查](sdk-model-tools.md#bounded-compatibility-checks)。

## 默认覆盖

| SDK / 配置 adapter | 文本 | 客户端函数工具 | SSE | 默认凭据变量 | 主要限制 |
| --- | --- | --- | --- | --- | --- |
| OpenAIChatProvider / chat-completions | 支持 | 支持 | 支持 | OPENAI_API_KEY | Chat Completions 兼容协议及显式图片输入；不支持需保留 opaque reasoning 状态的工具循环 |
| OpenAIResponsesProvider / openai-responses | 支持 | 支持 | 支持 | OPENAI_API_KEY | 原生文本、函数和显式图片输入；可配置 JSON-object／严格 Schema，拒绝需保留推理状态、媒体输出、服务端工具和非空 annotations |
| DeepSeekChatProvider / deepseek-chat | 支持 | 支持 | 支持 | DEEPSEEK_API_KEY | 固定 thinking.type=disabled 和 max_tokens；不支持思考模式工具续接或 seed |
| OpenAIResponsesReasoningProvider / openai-responses-reasoning | 支持 | 支持 | 支持 | OPENAI_API_KEY | 显式图片输入和原有序 reasoning/functions/phase 续接；续接需启用 model_continuation；线上型号及质量未验收 |
| DeepSeekThinkingProvider / deepseek-thinking | 支持 | 支持 | 支持 | DEEPSEEK_API_KEY | 显式思考续接；完整 reasoning 和原工具参数，需开启 model_continuation；线上型号与质量未验收 |
| AnthropicProvider / anthropic-messages | 支持 | 支持 | 支持 | ANTHROPIC_API_KEY | Messages 文本、客户端函数、显式图片输入、可选 JSON Schema 输出与工具参数增量 |
| AnthropicThinkingProvider / anthropic-thinking | 支持 | 支持 | 支持 | ANTHROPIC_API_KEY | 自适应思考、原块签名续接、显式图片输入与工具参数增量，需开启模型续接 |
| GeminiProvider / gemini-content | 支持 | 不支持 | 支持 | GEMINI_API_KEY | Developer API 原生文本、显式图片输入及可选 JSON Schema 输出 |
| GeminiFunctionProvider / gemini-functions | 支持 | 支持 | 支持 | GEMINI_API_KEY | 显式模型续接、原生函数签名及可选 JSON Schema 输出；Schema 与工具的厂商兼容范围单独验收 |

国内外满足 Chat Completions 契约的服务可用 base_url 接入；这不是所有服务/型号的兼容保证。原生 Anthropic 按 [Messages](https://platform.claude.com/docs/en/api/messages/create) 和 [Streaming](https://platform.claude.com/docs/en/build-with-claude/streaming) 转换 system、tool_use/tool_result 及结束/用量。旧 Gemini 文本适配器拒绝工具；新函数适配器通过[公共续接证据](model-continuation.md)保存签名与原始参数，需显式开启 Local／Temporal 续接模式。

## Claude 自适应思考和工具续接

选择支持 adaptive thinking 的 Claude 型号，并显式使用
`AnthropicThinkingProvider` 或 `anthropic-thinking`。以下设置可加入本地 Profile。

```toml
[profiles.providers.default]
adapter = "anthropic-thinking"
[profiles.providers.default.config]
model = "YOUR_ACTUAL_MODEL"
max_output_tokens = 4096
stream = true
reasoning_effort = "medium"

[profiles.components.model_continuation]
adapter = "native"
[profiles.components.model_history]
adapter = "complete"
```

SDK 接入时，为 Local 或 Temporal Runtime 设置 `model_continuation=True` 和
`model_history=CompleteModelHistory()`。继续原会话时，保留签名生成时的 system、
工具声明及历史前缀。使用者需要按实际型号选择支持的 effort。
[Claude 思考配置](https://platform.claude.com/docs/en/build-with-claude/thinking-steering-and-cost)
[Claude 工具续接及前缀要求](https://platform.claude.com/docs/en/build-with-claude/thinking#preserving-thinking-blocks)

默认请求 `display="omitted"`。JSON 和 SSE 都在完整响应后采纳决策。
签名、思考块和 redacted 块由原持久模型证据保存，按 Claude 原顺序续接，
用户文本流只展示普通文本。该入口涵盖自适应思考与客户端函数调用。
线上型号兼容、模型质量和各型号的结构化输出组合需要独立验证。

可通过 `relf-check-model --adapter anthropic-thinking --model YOUR_ACTUAL_MODEL`
运行有限兼容探针。设置 `ANTHROPIC_API_KEY` 或指定凭据变量名。

## Claude 原生结构化输出

通过 `AnthropicProvider(..., output_schema=schema)` 或 Profile 的
`anthropic-messages` 配置传入对象 Schema。适配器使用 Messages 的
`output_config.format`，并在收到完整最终响应后再次验证 JSON。
对象 Schema 的 `additionalProperties` 必须为 false，允许可选属性和非递归
本地引用。其他服务端约束取决于实际接口和型号。[Claude 结构化输出](https://platform.claude.com/docs/en/build-with-claude/structured-outputs)

```toml
[profiles.providers.default.config.output_schema]
type = "object"
required = ["status"]
additionalProperties = false
properties = { status = { type = "string" }, count = { type = "integer" } }
```

将同一个 Schema 传给 `AgentSpec(output_schema=schema)`，可以让原执行
引擎以对象形式提交最终结果。中间工具提案仍按原工具参数、审批和回执流程
处理。流式文本在最终校验完成前用于展示。截断、拒绝或 Schema 不匹配会
终止该模型响应。Schema 计入 Provider 发布身份，需用原 Schema 恢复已接受的
Run。本机协议／恢复验收见[记录](../architecture/reviews/2026-12-02-anthropic-structured.md)。

## Gemini 原生结构化输出

`GeminiProvider` 与 `GeminiFunctionProvider` 均支持
`output_schema=schema`。在 Profile 中，将上例同一张
`[profiles.providers.default.config.output_schema]` 表用于 `gemini-content`
或 `gemini-functions`。请求使用 `generationConfig.responseMimeType`
和 `responseJsonSchema`。可使用非递归本地引用、对象和数组等 JSON
Schema。完整响应在采纳前进行本地校验。将同一 Schema 传给
`AgentSpec(output_schema=schema)` 后，执行引擎以解析后的 JSON 提交结果。
[Gemini GenerateContent 结构化输出](https://ai.google.dev/gemini-api/docs/generate-content/structured-output)

`gemini-functions` 继续要求显式启用[模型续接](model-continuation.md)。
中间工具回合保留原函数 ID 和签名，按既有审批继续。Google 将 Schema 和工具
组合标为预览，按选定型号和账户独立验证。
[Gemini 工具与结构化输出](https://aistudio.google.com/docs/structured-output?generate-content=true#structured-outputs-with-tools)

Schema 会计入 Provider 发布身份。新 Run 可以切换模型，已接受的 Run
继续使用原 Provider 配置。[跨协议和恢复验收](../architecture/reviews/2026-12-02-gemini-structured.md)

Claude Messages、Gemini 和 OpenAI Responses 收到完整协议响应后，如果正文无法按配置的
Schema 接受，Local 与 Temporal 会保存 `output_schema_mismatch` 回执并结算原 Model
Action，Run 以 `provider_error` 失败。Responses SSE 须先验证增量与终帧一致。摘要和
记忆选择使用原阶段回执，分别回退到已固定上下文或结束选择。[验收记录](../architecture/reviews/2026-12-02-native-model-rejection-receipts.md)

## 用函数提交结构化结果

对具备函数调用能力的无状态模型，可显式使用
`ToolStructuredModelProvider`。把 Schema 配置在包装器，最终结果直接
是已验证的对象，Agent 可继续使用原业务工具。
这一入口对应模型的函数式结构化输出策略。
[LangChain ToolStrategy](https://docs.langchain.com/oss/python/langchain/structured-output#tool-calling-strategy)

```python
from relf_agent import OpenAIChatProvider, ToolStructuredModelProvider

schema = {
    "type": "object",
    "properties": {"count": {"type": "integer"}},
    "required": ["count"],
    "additionalProperties": False,
}
provider = ToolStructuredModelProvider(
    OpenAIChatProvider("YOUR_TOOL_CAPABLE_MODEL"),
    output_schema=schema,
)
```

在 Local 或 Temporal Profile 使用 `tool-structured`，通过
`output_schema` 声明结果，通过 `provider` 选择被包装的 Provider。

```toml
[profiles.providers.default]
adapter = "tool-structured"
[profiles.providers.default.config.provider]
adapter = "chat-completions"
config = { model = "YOUR_TOOL_CAPABLE_MODEL" }
[profiles.providers.default.config.output_schema]
type = "object"
required = ["count"]
additionalProperties = false
properties = { count = { type = "integer" } }
```

适配器保留模型收到的业务工具，并提供专用于提交结果的
`relf_submit_output` 函数。它是保留名称，提交结果必须独立成一个调用。
自由文本、混合提交和不匹配 Schema 的结果会拒绝整个模型决定。适配器
将合法结果直接交给原引擎，普通工具继续由原注册表、权限和审批处理。
对同一个 Agent 使用多模型时，可包装支持工具的原路由或有序主备。路由
按现有工具能力筛选，主备切换沿用已确认拒绝与流式边界。原生续接模型使用
其原有适配器。
[验收记录](../architecture/reviews/2026-12-02-tool-structured-output.md)

### 纠正不匹配 Schema 的结果

SDK 可通过 `ToolStructuredModelProvider.with_correction(provider,
output_schema=schema, max_corrections=1)` 选择纠正策略。Profile 在
`tool-structured` 的 `config` 下设置 `max_corrections`，范围 1–3。
省略该配置时，格式失败按原规则结束调用。

仅对完整收到的单个结果提交函数回复发送 `output_schema_mismatch`
反馈，使用原函数调用 ID。纠正请求只提供结果提交函数，和业务工具混合的
回复、自由文本、连接错误、截断及未完成的流仍沿原失败语义。准备好请求后，
Local 或 Temporal 重新检查原模型 Action 的准入。原 Run 已取消或超时会
阻止后续发送。SSE 逐次接收并关闭底层流，展示通过校验的那轮文本。

每次纠正都是额外的物理模型调用，沿同一个 Model Action 计入已知 token
用量和 `usage.relf_structured_output.corrections`。中间拒绝保留于
本次调用的模型历史，最终采纳后保存原 Model Action 回执。
[纠正验收](../architecture/reviews/2026-12-02-tool-output-correction.md)

完整收到的结果在严格模式或纠正耗尽时仍不符合 Schema，Local 与 Temporal
会在原 Model Action 保存拒绝原因和已知用量，Run 以 `provider_error` 失败。
读取超时而缺少完整响应时，原模型尝试仍记为未知。[结构化输出对照](structured-output-comparison.md#修复后的复验)

## DeepSeek 思考模式

DeepSeek 当前 [Chat API](https://api-docs.deepseek.com/api/create-chat-completion/) 默认思考模式启用；`deepseek-chat` 显式关闭，含 reasoning_content 且有工具时拒绝采纳。`deepseek-thinking` 显式开启并保存所有原 assistant 续接，包含最终回答；参数和历史要求见[思考模型指南](deepseek-thinking.md)。适配器不选择型号或悄悄切模式。若服务返回不支持的块、截断、拒绝、非法参数或不一致的结束原因，Provider 返回错误。

## 配置与首次使用

```sh
relf init my-model-agent --template model
cd my-model-agent
```

先编辑 runtime.toml，替换 YOUR_MODEL、选择实际协议和账户可用地址，然后通过自己的环境/凭据管理器提供密钥。模板拒绝未替换占位值，不能因 init 成功就认为模型已接通。调用真实服务可能收费。

国内协议配置示例不固定易变化的型号：

```toml
schema_version = 1
[default]
name = "assistant"
version = "1"
[[profiles]]
name = "assistant"
version = "1"
[profiles.providers.default]
adapter = "deepseek-chat"
[profiles.providers.default.config]
model = "YOUR_MODEL"
api_key_env = "MY_DEEPSEEK_CREDENTIAL"
max_output_tokens = 2048
temperature = 0.2
stream = true
```

将 YOUR_MODEL 替换为服务支持的实际型号再运行。修改 adapter 为 anthropic-messages 或 gemini-content 时也要改 model 和对应凭据变量。使用 chat-completions 时可配置 base_url 和 token_parameter（max_completion_tokens／max_tokens）。不会根据地址猜测参数或失败后重试另一种协议。

```sh
python -m agent_app --input '解释这段业务输入' --command-id task-001
relf --config runtime.toml resume RUN_ID
```

温度、top_p、stop、seed 为可选参数；省略时不发送。温度 Chat/Gemini 为 0–2，Anthropic 为 0–1；top_p 为 0–1，DeepSeek 要求 >0。stop 为 1–4 个非空字符串；seed 仅 Chat/Gemini，必须为有符号 64 位整数。参数进入实际非秘密 identity，变更后旧 Run 不能默默使用新配置。具体型号可能拒绝或忽略某些参数；没有参数自动路由或降级。

凭据通过 api_key 或对应环境取得，Profile 只保存 api_key_env 名称，显式变量缺失不回退厂商默认。不要把密钥放进 JSON/TOML、identity、输入或工具配置。配置声明、原适配器版本与数据需保留，历史恢复规则见 [运行装配](runtime-assembly.md)。

## 能力与流事件

`ModelCapabilities(text, tools, streaming, images)` 描述选定适配器的协议能力。配置 `[profiles.providers.default.config.capabilities]` 可关闭工具或流式输出。支持内嵌图片的适配器可显式设置 `images = true`。模型可用性、上下文和费用以实际账户和型号为准。

```python
from contextlib import aclosing
from relf_agent import OpenAIChatProvider, ModelCapabilities

# 凭据由应用环境提供；示例应在自己的 async 生命周期内使用。
provider = OpenAIChatProvider("YOUR_ACTUAL_MODEL", capabilities=ModelCapabilities(tools=False))
async with aclosing(provider.stream([{"role": "user", "content": "hello"}], [])) as stream:
    async for event in stream:
        if event.kind == "text":
            print(event.text, end="")
        else:
            completed_response = event.response
```

text 是临时展示，response 是唯一完整结果。工具参数片段只在 Provider 内拼接；完整结束、JSON 对象和用量校验后才返回 ToolCall，不能拿片段直接调用业务工具。SDK 使用者提前停止迭代须通过 aclosing 或显式 aclose 退出；借用的 HTTP client 不被关闭，自建的 client 随调用关闭。取消驱动的等待者不会取消 Engine 内部 shield 的执行；服务关闭仍按 [生命周期规则](extending.md) 停止实际任务、drain、close。

构造时 `stream=True` 表示 `complete` 使用 SSE 并收集完整结果。可显式选择 `StreamedModelProvider` 和 `StreamUpdatePolicy`，由原 Local 或 Temporal 执行权威记录有界展示事件，展示界面由应用接入。完整 `ModelResponse` 独立接收后再采纳，恢复以完整回执为边界。断流或无完整协议证据时不会产生新工具提案，已派发尝试的成本仍为未知。SSE 帧上限 1 MB，累计响应上限 4 MB，按字节计算。非流式上限用于 `httpx.post` 完整接收正文后的本地检查。[统一增量流](agent-stream-updates.md)

可选纯同步 validate_request 在实际 Harness 请求产生后、预算预留和派发前检查协议能力/形状；缺少此方法的旧自定义 Provider 保持兼容。方法只返回 None 或抛拒绝，不做 I/O、状态提交或授权；异步/惰性返回值拒绝。实际调用前再次检查，避免等待其他来源时发生变化。

## 按固定顺序切换模型

用 `FallbackModelProvider` 把明确允许接收同一请求的无状态模型组成一个
Provider，然后在 Agent 或每成员绑定中选择这个 Provider。配置两个到四个
候选，顺序随运行定义固定。Local 和 Temporal 共用该 Provider。参考
[LangChain 的模型切换接口](https://docs.langchain.com/oss/python/langchain/middleware/built-in#model-fallback)和
[OpenAI Agents SDK 的多 Provider 配置](https://openai.github.io/openai-agents-python/ref/models/multi_provider/)。

```python
from relf_agent import AnthropicProvider, FallbackModelProvider, OpenAIChatProvider

provider = FallbackModelProvider([
    OpenAIChatProvider("primary-model"),
    AnthropicProvider("backup-model"),
])
# 将此对象作为 SDK 的 default Provider。
```

JSON Profile 与 Temporal Profile 使用同一个适配器声明。子声明沿用
`ComponentRegistry` 中已有的内置和应用 Provider 工厂，异步工厂通过
`abuild` 构造，资源继续由原工厂和 Assembly 管理。

```json
{
  "default": {
    "adapter": "ordered-fallback",
    "config": {
      "routes": [
        {"adapter": "chat-completions", "config": {"model": "primary-model"}},
        {"adapter": "anthropic-messages", "config": {"model": "backup-model"}}
      ]
    }
  }
}
```

提交原请求前会校验候选的共同能力及各自的预检。内置 HTTP 适配器仅将
HTTP 429 以及常规 HTTPX 传输的连接／连接池失败标记为可切换。超时位置
无法确认、401／503、无效响应、业务拒绝和取消沿原失败返回。自定义
Provider 可用 `relf_agent.errors.ProviderUnavailable` 表示已确认的
前置拒绝，支持 `rate_limited`、`connection_unavailable`、
`provider_unavailable` 三种理由。声明者负责确保适配器没有已接收结果
或服务端状态要继续。

所有候选都实现 `stream` 时，可用原 `StreamedModelProvider` 转发增量。
第一条事件交给下游后，即使流没有完成也保持原失败，流关闭失败同样终止。
带模型原生续接身份的 Provider 在装配时会被拒绝。

成功响应的 `usage.relf_fallback` 记录从零开始的排序位置和之前的固定拒绝
分类。报告的 token 仍来自采用的模型响应。候选尝试在同一个 Provider
调用内发生，原模型 Action、额度和工具审批继续由执行引擎管理。此处的
执行额度与调用指标按 Provider 调用计量，模型供应商的账单按各自计量规则
处理。已采用或持久化的完整响应按原回执恢复。更换候选、排序或包装入口需
发布新运行定义。已有绑定到旧 HTTP 入口指纹的 Middleware 或 Streamed
Provider 运行继续使用匹配的历史包与 Worker。

## 按请求能力选择模型

`ModelRouter` 在每次无状态模型调用前检查已装配的候选。默认选择配置中
第一个能处理当前请求的路由。工具定义和消息中的工具调用历史都会要求工具
能力，图片消息要求图像输入能力。没有同时满足所有条件的候选时，请求在
派发前失败。

```python
from relf_agent import ModelRoute, ModelRouter, OpenAIChatProvider

provider = ModelRouter([
    ModelRoute(
        "small-text",
        OpenAIChatProvider("small-model"),
        match_tools=False,
        match_images=False,
        max_request_bytes=4096,
    ),
    ModelRoute("general", OpenAIChatProvider("general-model")),
])
```

Local 和 Temporal JSON／TOML Profile 都可以用 `model-router`。每条路由的
`provider` 是注册表中已有的 Provider 声明，支持同步和异步工厂。

```json
{
  "default": {
    "adapter": "model-router",
    "config": {
      "routes": [
        {
          "name": "small-text",
          "match_tools": false,
          "match_images": false,
          "max_request_bytes": 4096,
          "provider": {"adapter": "chat-completions", "config": {"model": "small-model"}}
        },
        {
          "name": "general",
          "provider": {"adapter": "chat-completions", "config": {"model": "general-model"}}
        }
      ]
    }
  }
}
```

`match_tools` 和 `match_images` 省略时只检查 Provider 的实际能力。大小
限制按框架规范化后的消息和工具 JSON 的 UTF-8 字节计算。SDK 可传入带版本
标识的同步 `ModelRoutePolicy`，根据工具和图片标志、字节数与候选名称做
确定性选择。策略只接收这些字段和已通过筛选的路由名称。路由、能力声明
和策略身份随运行定义固定。

只向选中路由发送请求，原 Provider 校验拒绝或调用失败会结束这次调用。
需要主备切换时，可以把 `FallbackModelProvider` 放在单条路由里。所有候选
都支持流式调用时，路由可以包装进原 `StreamedModelProvider`。模型原生
续接仍使用各自独立的 Provider 绑定。

选用的路由名称记录在 `usage.relf_route.selected`，既有 token 用量及
主备切换记录一并保留。路由名称会进入运行回执，应使用非秘密标识。审批
恢复和 History 回放继续读取原模型 Action 回执。

## 对同一模型做有界重试

`RetryModelProvider` 可在确认模型未接受请求时重发原请求。它适合单模型
部署，也可以放在路由或有序主备切换的单条路由里。默认在 0.25 秒和 0.5 秒后
重试，最多共三次调用。每个延迟对应一次重试，可配置一到三个延迟，每个为
0 到 5 秒。重试仍受原执行阶段期限及 Provider 单次请求超时约束。参考
[LangChain 的模型重试接口](https://docs.langchain.com/oss/python/langchain/middleware/built-in#model-retry)
与 [OpenAI Python SDK 的重试说明](https://github.com/openai/openai-python#retries)。

```python
from relf_agent import OpenAIChatProvider, RetryModelProvider

provider = RetryModelProvider(OpenAIChatProvider("primary-model"), delays=[0.25, 0.5])
```

Local 和 Temporal Profile 使用同一声明，支持已有的同步与异步 Provider 工厂。

```json
{
  "default": {
    "adapter": "model-retry",
    "config": {
      "provider": {"adapter": "chat-completions", "config": {"model": "primary-model"}},
      "delays": [0.25, 0.5]
    }
  }
}
```

重试仅处理原有的 `ProviderUnavailable`。标准 HTTP 适配器目前将 HTTP 429
及确定未发送前的连接失败映射为该错误。读取超时、认证失败、无效响应和
取消沿原失败路径处理。流式调用需要在收到任何事件前确认拒绝，并成功关闭
原流，才能等待重试。已收到文本或完整响应事件，或关闭失败时，本次调用
终止。SDK 调用取消后会停止后续尝试。Local 检查原 Run 状态和截止时间。
Temporal Worker 查询原 Workflow 是否仍允许该 Action。Temporal 的重试功能
需要 Python SDK 1.15 或更新版本，使用 Activity 的原 Client 查询。
仅支持无状态 Provider。[Temporal Activity API](https://python.temporal.io/temporalio.activity.html#client)

输入、延迟和 Provider 身份随原调用和运行定义固定。成功回执的
`usage.relf_retry` 记录选中 Provider 的调用次数及之前的拒绝分类，
既有 token 用量一并保留。叠加主备切换时，某条路由重试耗尽后按原切换规则
处理，最终回执保留所选 Provider 的重试信息及主备切换记录。所有尝试属于
原模型 Action。审批恢复读取已保存的回执，仍按原调用结算执行额度。
供应商账单以其计量规则为准。

## 验证矩阵

本地 HTTP/SSE fixture 验证三种协议的认证、地址、生成参数、文本/工具转换、用量、结束原因、碎片参数、错误脱敏及连接生命周期。Anthropic Agent 实测审批前不执行工具，批准后完成一次工具往返；默认 Chat identity 保留 dev8。DeepSeek 非思考 preset 的请求字段有本地证据。安装包的原任务恢复和独立模板另行验证，结果见 [实现进度](implementation-progress.md)。

早期 dev21 已保留小范围 DeepSeek 案例；后续 dev99 四条有限参考链路的真实模型证据见[冻结记录](../architecture/reviews/2026-10-13-phase1-business-chains.md)。其他在线账户／地区／型号兼容及通用任务质量仍未验收。使用者可在自己的环境提交最小文本、工具往返、流式完成/取消四种用例，记录型号、地址、日期与非秘密配置；通过后只标记该组合。该流程不替代 [M1 真实任务集](m1-acceptance.md)。上表显式 Responses／DeepSeek 推理续接子集已有实现；其余协议范围、厂商 SDK、多模态、按语义或负载自动路由、更多 Gemini 原生块及持久流事件仍待交付。
