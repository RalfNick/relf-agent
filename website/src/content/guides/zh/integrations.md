---
title: 集成与扩展
description: 连接模型、MCP、HTTP、CLI、Workspace 与 Skills，在既有执行协议内复用外部能力。
locale: zh
slug: integrations
sources: [docs/model-adapters.md, docs/managed-tools.md, docs/mcp-http.md, docs/http-tools.md, docs/cli-tools.md, docs/workspace.md, docs/workspace-writes.md, docs/skills.md, docs/sandbox.md, docs/extending.md, docs/agent-stream-updates.md]
---

## 先选择接入方式

| 已有能力 | 接入方式 | 应用需要明确什么 |
| --- | --- | --- |
| Python 业务函数 | `ToolRegistry.tool` / `register_function` | 参数 Schema、效果类别、版本、审批和核验 |
| MCP 工具服务 | `MCPToolSource` + stdio / HTTP Transport | 选中的工具、固定目标、凭据、策略与关闭 |
| 业务 HTTP JSON 接口 | `HTTPToolSource` | 固定 URL、GET／POST／PUT／PATCH、Schema、响应限制与效果语义 |
| 可信本地 CLI | `CLIToolSource` | 固定 argv、JSON 输入输出、环境与进程生命周期 |
| 文件资料 | Workspace 与受管理文件工具 | 固定根目录、相对路径、Scope 与读取额度 |
| 可复用操作说明 | Skill Catalog 与受管理加载 | 允许的技能、正文版本、来源与工具权限 |

所有工具仍通过注册表、授权、审批、Action 和回执协议执行。不要让模型直接选择任意 URL、可执行程序或宿主目录；这些目标由可信宿主配置。Python 函数的具体注册方式见[模型与工具](/zh/docs/models-tools/)。

## 模型按协议接入

| 协议系列 | 现有入口 | 选择提示 |
| --- | --- | --- |
| Chat Completions 兼容 | `OpenAIChatProvider` / `chat-completions` | 显式 model、base_url 与参数；兼容端点逐个验证 |
| OpenAI Responses | `openai-responses`；另有 reasoning 续接适配器 | 文本与客户端函数子集；推理状态需要专用适配和续接配置 |
| DeepSeek | `deepseek-chat` / `deepseek-thinking` | 非思考与思考续接显式选择，不自动切换 |
| Anthropic Messages | `anthropic-messages` | 文本与客户端工具；不推断 thinking 或多模态支持 |
| Gemini | `gemini-content` / `gemini-functions` | 前者为文本；函数调用使用专用适配器及续接配置 |

适配器声明其协议能力，具体账户、地区、型号、工具往返和流式取消仍需在你的环境验证。模型由应用明确选择，失败不会偷偷降级为离线结果或其他协议。密钥通过环境或可信凭据服务提供，Profile 保存凭据变量名。

原 Provider 的 SSE 片段用于临时展示，完整响应仍须校验并保存后才能采纳工具提案。a21 SDK 可显式用 `StreamedModelProvider`＋`StreamUpdatePolicy` 将有界展示记录写入原 Run 事件；这不是逐 Token 模型断点恢复。详细范围见[模型适配指南](repo:docs/model-adapters.md)。

## 运行一个真实的离线 MCP 工具

MCP starter 启动本地子进程服务，并使用独立 SQLite 业务回执库；它不需要模型密钥。当前 stdio 路径需要支持 POSIX 进程管理的环境。

```bash
relf init my-mcp-agent --template mcp
cd my-mcp-agent
python -m agent_app --value 3 --command-id first-change
relf --db .ralf/runs.sqlite --factory agent_app.runtime:create_engine \
  --format text inspect RUN_ID
```

把 `RUN_ID` 换成提交返回值。检查工具、参数和摘要，执行 `inspect` 输出的批准命令，再恢复：

```bash
relf --db .ralf/runs.sqlite \
  --factory agent_app.runtime:create_engine resume RUN_ID
```

示例业务按框架注入的 `effect_key` 去重；相同提交命令找回原 Run。它验证本地服务接入、审批与回执，不代表所有 MCP 服务兼容或模型任务质量。

### 处理 MCP 工具要求补填的表单

显式设置 `MCPToolSource(wire, durable_forms=forms)` 后，支持的工具调用可在原 Run 进入 `waiting_input`。客户端用原 `pending_id`、`target_digest` 和命令 ID 提交表单，再继续原调用。Temporal 组合要求 PostgreSQL EffectJournal 和默认 Python ToolExecutor，部署准入与工具增量流等组合另有限制。[Local／Temporal 配置与续传](repo:docs/mcp-http.md#在-local-run-等待-mcp-表单)

## 外部工具的策略由宿主决定

`register_tool_source` 只注册 `policies` 明确选择的工具。远端描述和 annotations 不能授予权限。`ToolPolicy` 默认采用保守的写入与审批策略；确认只读语义后才声明 `read_only`。

- **幂等写入：** 下游必须真正接受并按稳定效果键去重，不能只在框架中声明一个类别。
- **可查询写入：** 由 SDK 提供能查询原效果的 reconciler，核验不能隐式重做原操作。
- **HTTP：** 固定 GET 查询或 POST／PUT／PATCH JSON 入口；业务 URL、方法和请求头不由模型动态提供。它不是通用浏览器或任意 REST 代理。
- **CLI：** 固定程序与 argv、不隐式使用 shell。CLI 进程管理本身不是沙箱隔离。
- **MCP HTTP：** 使用已实现的 JSON／POST SSE 子集；OAuth、resources、prompts、tasks 等不能从“支持工具调用”推断获得。

超时或取消等待不证明远端业务已经停止。未知效果继续走[核验与恢复](/zh/docs/recovery/)，并等待实际调用和连接收尾。

## 固定 HTTP GET 与查询参数

`HTTPToolSource` 默认仍为 POST；a21 SDK 另支持显式 `method="GET"` 和参数映射。下面是异步启动工厂片段；先将固定端点替换为自己的可信接口，并确认它的只读语义，再调用工厂并将返回的 tools 注入应用：

```python
from relf_agent import HTTPToolSource, ToolDescriptor, ToolPolicy, ToolRegistry, register_tool_source

async def build_search_tools():
    tools = ToolRegistry()
    source = HTTPToolSource(
        ToolDescriptor("search", "Search records", {
            "type": "object",
            "properties": {"query": {"type": "string"}, "tags": {
                "type": "array", "items": {"type": "string"}, "minItems": 1}},
            "required": ["query"], "additionalProperties": False,
        }),
        "https://your-business.example/search",
        version="search-v1", method="GET",
        query_parameters={"query": "q", "tags": "tag"},
    )
    try:
        await register_tool_source(tools, source, policies={
            "search": ToolPolicy("1", effect="read_only", requires_approval=False),
        })
    except BaseException:
        await source.aclose()
        raise
    return tools, source
```

`{"query": "a b", "tags": ["a&b", "中文"]}` 编码为 `q=a+b&tag=a%26b&tag=%E4%B8%AD%E6%96%87`。可选映射参数缺省时不发送；列表变为重复参数。GET 接受字符串、有限数字、布尔值及非空标量列表，拒绝 null、对象、嵌套／空列表和未映射的实际参数；POST、PUT 和 PATCH 都不接受 `query_parameters`。

固定 URL 不含凭据、查询或 fragment；模型不能改变 host、path、方法或头。GET 不发送正文，原 JSON 输入和编码后查询各自受 `max_input_bytes` 限制；不要把秘密放入会被服务记录的查询参数。Source 不跟随重定向或自动重试，成功响应须为有界的有限 UTF-8 JSON。

直接注册只借用 Source。应用持有返回的 source，先排空实际执行并关闭 Engine／Runtime，再 `await source.aclose()`；Profile 使用异步 `RuntimeBuilder.abuild`／`TemporalRuntimeBuilder.abuild` 的 `tools/http-json` 工厂管理 owned Source。GET 不自动授予只读权限或免审批，仍使用原 ToolPolicy。完整 JSON／TOML 声明、效果与关闭边界见[HTTP 工具指南](repo:docs/http-tools.md)。

## 固定 PUT／PATCH 与空 204

写入方法由宿主固定。POST（默认）、PUT 和 PATCH 发送有字节上限的 JSON 请求体。显式设置 `allow_empty_204=True` 时，空的 HTTP 204 转为 JSON `null`，然后照常校验输出 Schema。空 200、可观察到的非法正文或错误的 204 framing 仍会失败。下面只声明 Source 与策略，示例域名不发请求。

```python
from relf_agent import HTTPToolSource, ToolDescriptor, ToolPolicy

ticket_status = HTTPToolSource(
    ToolDescriptor(
        "set_ticket_status", "Set a ticket status",
        {
            "type": "object",
            "properties": {
                "status": {"enum": ["resolved", "open"]},
                "effect_key": {"type": "string"},
            },
            "required": ["status", "effect_key"],
            "additionalProperties": False,
        },
        output_schema={"type": "null"},
    ),
    "https://your-business.example/tickets/INC-001",
    version="ticket-status-v1",
    method="PATCH",
    allow_empty_204=True,
)
ticket_policy = ToolPolicy(
    "1", effect="idempotent_write", requires_approval=True,
    effect_key_argument="effect_key",
)
```

当接收端确实使用稳定的 `effect_key` 去重时，将上面的策略作为 `policies={"set_ticket_status": ticket_policy}` 传给 `register_tool_source`。SDK 注入原 effect key，调用者只填写 `status`。HTTP 方法、204 或超时本身都不能证明写入结果。出现不确定结果时检查原 Run／Action 和下游状态，按[审批与恢复](/zh/docs/recovery/)处理。JSON／TOML 的 `tools/http-json` 声明使用 `method` 与 `allow_empty_204` 字段。完整配置与关闭说明见[HTTP 工具](repo:docs/http-tools.md)。

## Workspace、Skills 与 Sandbox

**Workspace** 把文件访问限制在宿主选择的根目录及允许范围，提供受管理的读取能力；写入需选择对应能力并遵守版本与比较交换契约。`Scope.workspace` 是逻辑范围，不是文件系统目录或登录身份。

**Skills** 保存可复用的操作说明。目录元数据、正文和摘要固定版本，模型读取说明后仍只能使用已授权工具。加载一个 Skill 不等于执行其中的脚本，也不替代审批。

**Sandbox** 是单独选择的执行能力。已有 Docker 默认实现要求宿主准备 Linux Docker Engine 与本地不可变镜像；不会自动启动 Docker、拉镜像或注入凭据。其工具策略和资源限制按[Sandbox 指南](repo:docs/sandbox.md)配置。

这些组件在 Alpha 中按实验性范围显式启用；不存在“导入 SDK 就拥有所有系统权限”的默认路径。

## 只替换需要的一层

Provider、ToolSource、Context、记忆、检索器、Embedding 和执行器提供各自的扩展契约。结构端口通常不要求继承框架类；实现需提供稳定身份、正确的同步／异步方法、已完成返回值及资源关闭方式。

纯策略负责提出选择，不能执行网络、模型或存储调用。需要异步构造的组件使用 `abuild` 等已有入口；直接注入的资源按 owned／borrowed 规则关闭。详见[扩展契约](repo:docs/extending.md)及[运行与部署](/zh/docs/operations/)。


## 扩展返回值与关闭责任

自定义控制／事件端口返回有限 JSON 与已完成的类型化状态、回执；协程、锁、循环数据和非法状态会在复制前拒绝。拒绝返回值不撤销已受理命令，修正适配器后以原 ID、原请求找回回执。嵌套原生对象仍由生产方处置，框架不执行其中的 coroutine。

`BuildContext.own()` 在关闭开始后拒绝新增资源；创建方关闭被拒绝对象。CLI 自定义工厂的同步 close 须真正完成并返回 None；失败或返回惰性对象会报告 `validation_error`／退出码 2，原 Run 仍可能已受理或完成。保留原请求、Engine、租约及 cleanup 句柄，修复后重试原清理和回执恢复。异步客户端使用原 async 装配，不放入同步关闭契约。详见[扩展契约](repo:docs/extending.md)与[恢复](/zh/docs/recovery/)。

模型／工具展示的完整离线例子见[运行与部署](/zh/docs/operations/)。
