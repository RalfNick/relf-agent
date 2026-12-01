# Claude 多文件审阅与分步发布

`ClaudeMultiFileEdit` 把宿主选定的两个或三个文件复制到隔离工作区。一次 Claude Action 生成整个候选，审阅视图同时列出所有 diff。发布沿选定顺序为每个文件生成一个原 Workspace Action，由操作者逐文件批准。

首批支持替换已有的普通 UTF-8 文本文件，每个文件最多 1024 字节，支持可打印字符、LF 和制表符。宿主路径沿用单文件规范，并拒绝重复路径和大小写别名。Claude 只接收 `file-1.txt` 等固定逻辑名，每个选定文件都须生成变更。实际写入候选目录的是容器内固定 Worker。模型调用沿用无网络容器和宿主受控出口。[单文件边界](claude-file-edit.md) · [模型出口](claude-readonly-runner.md#宿主受控模型出口)

## 装配与操作

使用当前 wheel 构建固定 Linux 镜像，沿用原 SDK、CLI 和宿主模型出口。以下变量由宿主提供，其中 `workspace` 是已经打开的可写 Workspace。

~~~python
from relf_agent import LocalEngine, SQLiteStore
from relf_agent.claude_model_sandbox import ClaudeMultiFileSandbox
from relf_agent.claude_multi_file_edit import (
    ClaudeMultiFileEdit,
    capture_claude_files_baseline,
)

baseline = capture_claude_files_baseline(workspace, scope, ["settings.txt", "docs/notes.txt"])
sandbox = ClaudeMultiFileSandbox(
    docker_socket, image_id, version="claude-files-1", scopes=(scope,),
    lease_root_path=private_lease_dir, memory_bytes=1073741824, egress=egress,
)
await sandbox.aopen()
edit = ClaudeMultiFileEdit(sandbox, workspace, baseline)
engine = LocalEngine(
    SQLiteStore("runs.sqlite"), scope=scope, providers=edit.providers,
    tools=await edit.tool_registry(),
)
handle = engine.submit(edit.definition, "Apply the approved setting to both files.",
                       command_id="submit-file-batch")
~~~

宿主保存原 `baseline` JSON，用于重建同一装配。它固定 Workspace、Scope、目标路径顺序、每个原版本和内容摘要。运行 `await engine.drive(handle.run_id)` 取得 `claude_files_draft` 待批项。允许起草后再次推进，得到首个 Workspace 发布待批项。

~~~python
review = edit.preview(engine.status(handle.run_id))
for item in review["files"]:
    print(item["path"], item["state"], item["diff"])
approval = review["approval"]
# 在操作者确认当前文件后执行
engine.approve(approval["run_id"], approval["action_id"], approval["digest"],
               command_id="publish-first-reviewed-file")
~~~

`proposal_digest` 标识整个原候选。`approval` 只指向当前可批准的文件，包含原 Run、Action、路径和摘要。审阅逐项核对实际发布 Action 的顺序、目标版本和正文。再次推进会显示前一项已确认的回执和下一个待批项。每个文件的批准使用独立命令 ID，同一次批准的重试复用其原 ID。

版本冲突、拒绝或取消会停住该 Run 的后续发布。早先已完成的文件及回执保留。冲突时原 Workspace 的版本校验保留并发修改，原 Run 根据受管 Action 的效果证据显示失败或待核验。

需要还原已确认发布的文件时，保留原基线和权威诊断，使用独立的[受控回退](claude-file-rollback.md)逐文件审阅和批准。

## Temporal 恢复

沿用[单文件 Temporal 装配](claude-file-edit.md#装配-temporal-与恢复)和初始化后的 PostgreSQL EffectJournal。使用 `await edit.tool_registry(temporal_client=client, recovery_journal=journal)`、`edit.providers` 和 `edit.definition`。审阅通过 `edit.preview(await engine.status(run_id))` 获取。

- 若第一项已经确认，替换 Worker 从原 History 读取回执与下一项待批，原审批摘要保持一致。
- 若文件已写入、原实际结束证据已记录、Activity 返回丢失，等待原 Action 进入 `outcome_unknown`，再调用 `engine.reconcile(run_id, action_id, query=True, command_id=...)`。原 Workspace 或效果日志提供回执，History 继续推进到下一项。已写入的原文件与效果键保持一致，草稿和原发布 Action 都不自动重跑。
- 缺少可信的原执行结束证据时，后续发布继续等待原核验。文件回执和处理器结束分别由原契约确认。

## 验收

固定 Linux ARM64 镜像、Claude SDK 0.2.189、CLI 2.1.332 及 `deepseek-flash` 验证 Local 与 Temporal。测试使用合成输入，包含三文件顺序发布、第二文件版本冲突、部分发布后的拒绝或取消、重复审批，以及实际 Worker 失联与 History 回放。

设置 `RELF_CLAUDE_BATCH_IMAGE`、`RELF_CLAUDE_OFFLINE_SOCKET`、`RELF_CLAUDE_TEMPORAL_ADDRESS` 和 `RELF_CLAUDE_POSTGRES_DSN` 后运行：

~~~sh
python -m pytest -q tests/test_claude_multi_file_edit.py tests/test_claude_multi_file_edit_service.py
~~~

Ubuntu `remote-contracts` 继续沿原候选独立验收。
