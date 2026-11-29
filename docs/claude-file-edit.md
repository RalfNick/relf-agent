# Claude 单文件审阅发布

`ClaudeFileEdit` 把已有 Workspace 的一个 UTF-8 文本文件复制到隔离容器内，生成候选变更和统一 diff。一个顺序 Workflow 负责起草和发布，两步均使用原 Run 的 Tool Action 与审批回执。

容器内的 Claude 只看到逻辑文件 `target.txt`。它通过现有快照工具读取内容，并返回一份 JSON 替换正文。固定 Worker 在临时工作区写入该正文，核对实际文件的字节和摘要。容器保持无网络、无宿主挂载及只读根文件系统，模型请求由第七批的宿主受控出口转发。[宿主出口与镜像准备](claude-readonly-runner.md#宿主受控模型出口)

首批支持替换一个已有的普通文件。文件上限 3072 字节，允许可打印 UTF-8、LF 和制表符，diff 上限 12 KiB。目标是宿主选定的规范相对路径，各路径组件以字母、数字、下划线或连字符起始。Workspace 的保留路径、版本匹配和文件类型限制仍适用。[Workspace 写入](workspace-writes.md)

## 装配 Local

使用同一版本 wheel 搭建固定 Linux 镜像，镜像内的 Claude SDK 和 CLI 沿用原版本。示例中的 `workspace` 是已经打开的可写 Workspace，`scope` 是对目标有访问权的宿主作用域。

~~~python
import os

from relf_agent import LocalEngine, SQLiteStore
from relf_agent.claude_file_edit import ClaudeFileEdit, capture_claude_file_baseline
from relf_agent.claude_model_egress import ClaudeModelEgress
from relf_agent.claude_model_sandbox import ClaudeFileSandbox

baseline = capture_claude_file_baseline(workspace, scope, "settings.txt")
sandbox = ClaudeFileSandbox(
    docker_socket,
    installed_image_id,
    version="claude-file-1",
    scopes=(scope,),
    lease_root_path=private_lease_dir,
    memory_bytes=1073741824,
    egress=ClaudeModelEgress(
        model="deepseek-flash", api_key=os.environ["DEEPSEEK_API_KEY"]
    ),
)
await sandbox.aopen()
edit = ClaudeFileEdit(sandbox, workspace, baseline)
engine = LocalEngine(
    SQLiteStore("runs.sqlite"), scope=scope, providers=edit.providers,
    tools=await edit.tool_registry(),
)
run = engine.submit(edit.definition, "Change the setting; preserve unrelated lines.",
                    command_id="file-edit-submit")
~~~

宿主把 `baseline` 作为当次装配的可信 JSON 保存。它绑定 Workspace 身份、Scope、原文件版本和正文摘要。替换 Worker 从宿主保存的原快照重建装配；新任务需要新基线。

运行 `await engine.drive(run.run_id)` 取得 `claude_file_draft` 待批项。操作者允许起草后，用原 `action_id` 和 `digest` 提交批准，再次推进会得到 `workspace_write_text` 待批项。此时原 Workspace 仍保留原文件。

~~~python
review = edit.preview(engine.status(run.run_id))
print(review["diff"])
# 仅在操作者审阅并确认后调用
receipt = engine.approve(
    review["run_id"], review["action_id"], review["digest"],
    command_id="reviewed-file-publish",
)
result = await engine.drive(run.run_id)
~~~

`preview()` 用 Run、Action、Scope、原 Workspace 工具和写参数重算待批摘要。审核者可同时核对目标路径、原版本和前后内容摘要。批准绑定原来的替换正文；发布直接走现有 Workspace 比较并交换和效果回执。使用相同命令 ID 重试同一批准会得到原回执。版本冲突时原发布不会覆盖新版本。

拒绝发布使用原 `approve(..., approved=False)`。发布前取消沿原 `cancel`，正在执行的写入按既有 Workspace 效果核验。原生草稿仍活跃时取消会关闭宿主转发并退役原容器。宿主先收尾执行与 `edit.aclose()`，然后关闭借用的 Sandbox 和 Workspace。

## 装配 Temporal 与恢复

使用同一个 `edit.definition`。先初始化原 PostgreSQL EffectJournal，再以 `await edit.tool_registry(temporal_client=client, recovery_journal=journal)` 装配工具。将 `edit.providers`、该工具表、同一 journal 和 `ToolExecutionOwner` 交给 `TemporalRuntime`，并用 `runtime.manifest` 创建执行入口。

提交、查看、批准和取消使用原 Temporal Run。审阅入口为 `edit.preview(await engine.status(run_id))`。替换 Worker 复用原 Docker daemon、租约、Workspace、基线、Temporal namespace 和 PostgreSQL，读取已经存在的发布待批项。起草时 Worker 失联需要先等待原 Action 进入待核验，再沿原取消与 `reconcile(query=True)` 退役。原任务始终只派发一次。[Worker 失联恢复](claude-readonly-runner.md#worker-失联后的停止与恢复)

## 验收

真实服务验收使用 Linux ARM64、Claude SDK 0.2.189、CLI 2.1.332 和 `deepseek-flash`。使用当前 wheel 构建固定测试镜像后，设置 `RELF_CLAUDE_FILE_IMAGE`、`RELF_CLAUDE_OFFLINE_SOCKET`、`RELF_CLAUDE_TEMPORAL_ADDRESS` 和 `RELF_CLAUDE_POSTGRES_DSN`。凭据留在宿主测试环境。

~~~sh
python -m pytest -q tests/test_claude_file_edit.py tests/test_claude_file_edit_service.py
~~~

验收覆盖批准、拒绝草稿与发布、重复审批、取消、版本冲突、草稿期间失联、待发布时失联及 History 回放。待发布时替换 Worker 使用同一 diff、Action 和审批摘要，Workspace 仅产生一条写入回执。Ubuntu `remote-contracts` 继续沿原候选独立验收。

两个或三个文件使用[多文件审阅与分步发布](claude-multi-file-edit.md)，各文件保留独立版本和发布审批。
