# Agent 图片输入

开发 SDK 的 `VisionInput` 把一段提示和一组内嵌图片提交给当前 Agent Run。Local 和 Temporal 使用相同的入口。启用图片能力的 Provider 收到原始图片，应用仍可使用原工具声明、审批、恢复和事件流。

```python
import asyncio
from pathlib import Path

from relf_agent import (
    AgentSpec, ImagePart, LocalEngine, ModelCapabilities, OpenAIResponsesProvider,
    Runtime, SQLiteStore, ToolRegistry, VisionInput,
)


async def main():
    provider = OpenAIResponsesProvider(
        "YOUR_VISION_MODEL",
        capabilities=ModelCapabilities(images=True),
    )
    request = VisionInput(
        "What does the screenshot show?",
        [ImagePart.from_bytes(Path("screenshot.png").read_bytes(), mime_type="image/png")],
    )
    engine = LocalEngine(
        SQLiteStore("vision.sqlite"), providers={"default": provider}, tools=ToolRegistry(),
    )
    async with Runtime(engine, owned=True) as runtime:
        agent = runtime.create_agent(AgentSpec("inspector", "Describe visible evidence."))
        result = await agent.run(request, command_id="inspect-001", wait_timeout=90)
        print(result.snapshot.state, result.snapshot.result)


asyncio.run(main())
```

使用前替换 `YOUR_VISION_MODEL`，通过环境提供 `OPENAI_API_KEY`，并准备大小符合下方限制的本地 PNG。Profile 为选定 Provider 显式打开能力。默认纯文本 Provider 的发布标识保持兼容。

```toml
[profiles.providers.default.config.capabilities]
images = true
```

Chat Completions 和 Responses 分别生成 `image_url` 和 `input_image`，Anthropic 使用 Messages 的内嵌 `image`，Gemini 使用 GenerateContent 的 `inlineData`。Responses Reasoning 和 Gemini Functions 还沿用各自的原生续接契约。选择服务实际支持视觉输入的型号。[OpenAI 图片输入](https://developers.openai.com/api/docs/guides/images-vision) · [Anthropic Vision](https://platform.claude.com/docs/en/build-with-claude/vision) · [Gemini 图片输入](https://ai.google.dev/gemini-api/docs/image-understanding)

- 原生 Agent 接收 PNG、JPEG 和 WebP，每个请求最多 4 张、解码后合计 256 KiB。调用方提供图片字节，框架按声明类型和文件头校验，并采用固定的 Base64 编码。
- Run 接受时固定图片，重复命令的身份也包含图片。审批恢复时，模型仍收到原图片。检索、长期记忆、历史摘要和文本上下文预算处理原提示文本。自定义 Harness 须保留当前用户提示在原位置，附图在实际 Provider 派发前合成。自定义 Provider 需声明 `ModelCapabilities(images=True)`，并处理用户消息中 `text` 和 `image` 两类块。
- 图片进入 Local 执行存储或 Temporal History。图片资料的访问和保留适用执行存储的治理。当前验收覆盖协议夹具、SQLite 重开与本机 Temporal Worker 切换，具体线上型号需独立验收。

本地源码定向回归 550 项通过。隔离诊断 wheel 定向回归 220 项通过，入门示例通过模拟 HTTP 运行，3 份原有 DAG History 在安装环境回放通过。

## 在 Session 提交图片

Local 和 Temporal Session 可以直接接收 `VisionInput`。

```python
session = await agent.open_session("case-17", command_id="open-case-17")
turn = await session.submit(request, command_id="inspect-screenshot")
outcome = await turn.wait(wait_timeout=90)
```

同一个命令 ID 与原图片一起重试会返回同一个 Turn 和回执。修改图片或文字需要新的
命令 ID。等待审批后重开 SQLite 或替换 Temporal Worker，仍可用原 Run 和审批回执继续。

当前 Turn 中获准读图的模型请求包含原图。后续 Turn 的会话记录包含提示文字和已采纳
结果。后续问题需要模型重新查看图片时，将其随新的 `VisionInput` 提交。Temporal 的
Session 协调 Workflow、业务 Run History 和部署准入 Registry 都可能保存原图。
部署时按这些状态存储的访问权限及保留策略管理媒体。

顺序 Workflow、静态图、Team 和动态 Workflow 可使用同一个 Session SDK。图节点用
`include_images`，Team 与动态 Workflow 用 `image_members` 指定读图成员。等待审批时，
Session 仍由原 Turn 占用。重连后通过该 Turn 的 `pending()` 找到原审批所在 Run。

Temporal 编排需选择普通 Session 及对应编排的图片 Release。以下示例配置顺序
Workflow。图、Team、动态 Workflow 分别使用 `enable_vision_graphs`、
`enable_vision_teams`、`enable_vision_dynamic_workflows`。

```toml
[profiles.execution]
enable_sessions = true
enable_vision_workflows = true
enable_vision_session_workflows = true
```

### 部署准入型 Temporal Session

创建具有 `DeploymentAdmissionPolicy` 的装配时，选择如下配置。图、Team、顺序
与动态 Workflow 还要选择各自的图片开关。 [部署准入配置](deployment-admission.md)

```toml
[profiles.execution]
enable_sessions = true
deployment_sessions = true
enable_vision_deployment_sessions = true
```

图片参与 Registry 的原命令去重、Turn 回执和根 Run 认领。审批等待期间继续占用
原部署名额，原 Run 退休并发布会话结果后可提交下一轮。当前执行信封包括图片和
固定配置，受部署准入请求大小限制。

客户端和 Worker 使用同一发布身份和队列。已有带图 Turn 恢复时使用原 Release。

## 用 Artifact 在后续 Turn 复用图片

`ImageArtifacts` 使用宿主选定的 `ArtifactView`。它可使用内存、SQLite、文件或实现
`AsyncArtifactStore` 的后端。引用可以通过 `to_dict()` 保存，重开后用
`ArtifactReference.from_dict()` 还原。

```python
from relf_agent import ArtifactBindingResource, ArtifactReference, ImageArtifacts, SQLiteArtifactStore

with SQLiteArtifactStore(".ralf/images.sqlite") as backend:
    resource = ArtifactBindingResource(
        backend, version="1", namespaces=("screenshots",), default_namespace="screenshots",
    )
    images = ImageArtifacts(resource.select({}, authenticated_scope))
    earlier = ArtifactReference.from_dict(saved_reference)
    latest = await images.put(current_image)
    request = await images.load("Compare the earlier and current screenshots.", [earlier, latest])
    turn = await session.submit(request, command_id="compare-screenshots-2")
```

第一次保存图片时，调用 `await images.put(image_part)`，然后保存返回引用的
`to_dict()`。加载时，SDK 先核对整组引用的 Scope、命名空间、后端、大小和有效期，
再校验读取到的内容，并生成有界 `VisionInput`。引用顺序也是模型收到图片的顺序。

加载发生在提交之前。Run 接受后保存已校验的图片快照，后续 Artifact 过期或删除仍可用
原 RunRef 审批和恢复。保留 `VisionInput` 可重试原提交命令，保留 RunRef 可直接附着
原 Run。删除 Artifact 仍按原后端的保留规则处理，Run 和 History 中的快照遵循执行存储的
治理。后端由宿主管理。取消了同步 Artifact 读取的等待时，关闭后端前先等待
`await resource.wait_for_calls()`。

## 通过 HTTP 提交带图任务

宿主为固定的 Agent、顺序 Workflow、静态图、Team 或动态 Workflow 开启
`LocalA2AService(..., enable_image_input=True)` 或
`A2AApplication(..., enable_image_input=True)`，并为读图成员配置启用视觉能力的
Provider。静态图通过 `include_images` 声明接收节点，Team 和动态 Workflow 通过
`image_members` 声明成员。Temporal 部署还要为客户端、队列与 Worker 选择对应
能力的 Release。Agent Card 中的 `urn:relf:a2a:image-input:v1` 公布媒体格式、
图片张数和请求字节上限。

```python
from contextlib import aclosing
from relf_agent import A2AClient

async with aclosing(A2AClient(rpc_url, headers=host_authorization_headers)) as client:
    task = await client.send_message("inspect-screenshot-01", request)
    current = await client.get_task(task["id"])
```

这里的 `request` 是前面的 `VisionInput`，也可以由 `ImageArtifacts.load()` 得到。
JSON-RPC 接收一个置于首位的文字部分，后接 1–4 个包含 `mimeType` 和 `bytes` 的
`FilePart`。带 URI、文件名或附加元数据的提交会在接受前拒绝。只接受新 Task。
[A2A 0.3 内嵌文件结构](https://a2a-protocol.org/v0.3.0/specification/#652-filepart-object)

`max_request_bytes` 约束整个 HTTP 请求。默认 256 KiB，包含 Base64、提示和 JSON-RPC
字段，因此可提交的原始图片总大小低于本地 SDK 的 256 KiB 上限。

发生断线或回执未完成时，用原 `messageId` 和完整原图片请求重试。Inbox 保存请求
摘要及原 Run 回执，图片由原执行存储保留。原回执已完成时可用
`get_by_message(message_id)` 查询。宿主启用 `enable_run_controls=True` 后，客户端
可用 `get_pending_controls(task["id"])` 找到拥有审批的 Task，并用返回的
`ownerTaskId` 批准原 Action。事件可沿同一根 Task 游标继续观察。
[查找审批所有者](http-run-controls.md#find-the-owner-of-a-nested-control) · [订阅运行事件](http-events.md#consume-from-the-python-sdk)

## 用顺序 Workflow 检查图片并生成报告

`WorkflowSpec` 可以在根 Run 接收同一个 `VisionInput`。首步使用支持图片的 Provider，
后续步骤以各自的 Provider 处理前一步已采纳的结果。

```python
from relf_agent import AgentSpec, WorkflowSpec

review = WorkflowSpec(
    "screenshot-review",
    [
        AgentSpec("inspect", "Extract visible evidence.", provider="vision"),
        AgentSpec("report", "Summarize the verified evidence.", provider="text"),
    ],
)
run = await runtime.create_agent(review).submit(request, command_id="review-01")
outcome = await run.wait(wait_timeout=90)
```

首步可使用原审批和工具。恢复时首步仍处理原图，之后的步骤沿用顺序 Workflow 的
结果传递。Local 直接使用当前 SDK。Temporal Worker 通过
`TemporalRuntime(..., enable_vision_workflows=True)` 或以下 Profile 声明发布该能力。

```toml
[profiles.execution]
enable_vision_workflows = true
```

Temporal 客户端与 Worker 使用同一已启用的 Release 和对应队列。该选项默认关闭。
顺序 Workflow 可通过 SDK 或 HTTP 提交独立的带图 Run。见[HTTP 接入](#通过-http-提交带图任务)。

## 在图 Workflow 中指定读图节点

将 `VisionInput` 提交给独立的静态图 Run。在每个需要原图的 Agent 节点
设置 `include_images=True`，并使用默认的 `ValueRef()` 接收原始输入。

```python
from relf_agent import AgentSpec, GraphNode, GraphWorkflowSpec, ValueRef

flow = GraphWorkflowSpec(
    "image-review-graph",
    [
        GraphNode(
            "inspect",
            agent=AgentSpec("inspect", "Extract visible evidence.", provider="vision"),
            include_images=True,
        ),
        GraphNode(
            "report",
            agent=AgentSpec("report", "Summarize the evidence.", provider="text"),
            depends_on=("inspect",),
            input=ValueRef("inspect"),
        ),
    ],
    output=ValueRef("report"),
)
run = await runtime.create_agent(flow).submit(request, command_id="graph-review-01")
outcome = await run.wait(wait_timeout=90)
```

同一个图也可接受普通文本。提交带图请求时至少需要一个声明接收图片的节点。该声明
只适用于绑定完整原始输入的 Agent 节点。图的条件、输入映射、共享状态以及其他
节点沿用原有 JSON 值，根输入在这些路径上是 `VisionInput.text`。并行分支各自
按声明接收输入。审批和恢复使用原 Run 与 Action 中的证据，恢复后的读图节点继续
收到原图。对外事件和诊断省略原始图片数据。Temporal 的原始 History 保存运行恢复
所需的输入，按业务数据管理访问与保留。

Local 串行和并行图可直接使用。Temporal 客户端与 Worker 使用同一启用
`TemporalRuntime(..., enable_vision_graphs=True)` 的 Release 和对应队列。
Profile 可配置以下选项，默认关闭。

```toml
[profiles.execution]
enable_vision_graphs = true
```

SDK 和 HTTP 都可提交独立的带图静态图 Run。见[HTTP 接入](#通过-http-提交带图任务)。

## 在 Team 中指定读图成员

在独立的 Team Run 中声明允许收到原图的成员别名，再提交 `VisionInput`。
`image_members` 中的别名必须是 Team 的直接 Agent 成员。成员每次被策略选中
时，都可收到同一张原图，并保留这次委派生成的输入。

```python
from relf_agent import AgentSpec, TeamSpec

reviewers = TeamSpec(
    "photo-review",
    {
        "inspect": AgentSpec("inspect", "Extract visible evidence.", provider="vision"),
        "report": AgentSpec("report", "Summarize the findings.", provider="text"),
    },
    image_members=("inspect",),
)
run = await runtime.create_agent(reviewers).submit(request, command_id="team-photo-01")
outcome = await run.wait(wait_timeout=90)
```

Team 策略使用 `VisionInput.text` 作为任务输入。默认顺序策略还会为成员提供
已完成结果。选出的普通成员接收策略生成的文本或 JSON，读图成员的模型请求
在同一条用户消息中收到业务输入和原图。也可使用接收文本任务的 Supervisor
或自定义策略。Router 的对象任务入口需要单独的路由字段。

Local 直接支持此入口。Temporal 需让客户端和 Worker 使用同一开启
`TemporalRuntime(..., enable_vision_teams=True)` 的 Release 和对应队列。
Profile 可使用以下配置，默认关闭。

```toml
[profiles.execution]
enable_vision_teams = true
```

重连后审批原成员 Run 的待处理 Action。Temporal History 和 Local 执行记录
保存运行恢复所需的图片快照，需要按业务数据管理访问与保留。Team 图片入口
使用独立根 Run，由宿主选择图片接收者。

## 在动态 Workflow 中指定读图成员

动态 Workflow 支持通过 `image_members` 指定接收原图的直接 Agent。
该名单由宿主在定义中固定，适用于平面计划和动态 DAG。规划器和验证器的
任务输入是 `VisionInput.text`，并可继续使用已完成节点的业务结果。

```python
from relf_agent import AgentSpec, DynamicWorkflowSpec

review = DynamicWorkflowSpec(
    "evidence-review",
    {
        "inspect": AgentSpec("inspect", "Extract visible evidence.", provider="vision"),
        "report": AgentSpec("report", "Summarize confirmed evidence.", provider="text"),
    },
    plan_mode="dag",
    image_members=("inspect",),
)
run = await runtime.create_agent(review).submit(request, command_id="plan-photo-01")
outcome = await run.wait(wait_timeout=90)
```

默认 DAG 规划器按已登记成员构建计划。替换规划器可以选择成员和输入映射。
授权的 Agent 收到原图和实际节点输入。重规划复用同一名单与原图快照，
计划修订会校验已派发节点的原成员和输入。

Temporal 客户端和 Worker 使用同一启用
`TemporalRuntime(..., enable_vision_dynamic_workflows=True)` 的 Release 与对应队列。
Profile 可使用以下设置，默认关闭。

```toml
[profiles.execution]
enable_vision_dynamic_workflows = true
```

SDK 和 HTTP 都可提交独立的带图动态 Workflow。History 和 Local 执行记录保留
恢复所需的原图，公开事件与诊断省略请求中的图片数据。
