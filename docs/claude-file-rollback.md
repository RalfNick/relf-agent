# 多文件发布后的受控回退

`ClaudeFileRollback` 从原 [多文件发布](claude-multi-file-edit.md) 的基线、权威 Run 诊断和 Workspace 持久回执生成回退计划。先展示逆向 diff，再提交独立的顺序 Workflow。按原发布的逆序处理，每个文件都有自己的 Workspace Action、审批和效果回执。原发布 Run、Claude 起草和已完成的发布 Action 保留，回退过程无模型或 Docker 调用。

## 预览与逐文件批准

宿主应保留原始 `baseline` JSON 和可查询原效果回执的 Workspace。使用与原发布相同的 Scope，待发布 Run 结束且原处理器停止后，从执行后端取 `diagnostics`。如果原写入已有持久回执、尚未被原 Run 采纳，先核验该 Action 再规划回退。

~~~python
from relf_agent import LocalEngine, SQLiteStore
from relf_agent.claude_file_rollback import ClaudeFileRollback

original = publication_engine.diagnostics(publication_run_id)
rollback = ClaudeFileRollback(workspace, baseline, original)

for item in rollback.preview()["files"]:
    print(item["path"], item["expected_version"], item["diff"])

engine = LocalEngine(
    SQLiteStore("rollback-runs.sqlite"),
    scope=scope,
    providers=rollback.providers,
    tools=await rollback.tool_registry(),
)
handle = engine.submit(rollback.definition, rollback.input, command_id=rollback_command_id)
review = rollback.preview(await engine.drive(handle.run_id))
~~~

可用 `paths=[...]` 明确选择已确认发布文件的子集。默认展示全部已确认文件。审阅数据包含每个原发布 Action ID、原回执、目标版本、逆向 diff 和当前回退状态。

操作者核对当前 `approval` 指向文件的 diff 后，以该回退 Run 的 `run_id`、`action_id` 和 `digest` 调用 `engine.approve(..., command_id=...)`。每个文件使用独立命令 ID。网络重试使用同一 ID，返回原审批回执。再次推进 Run 并读取同一个审阅入口，查看回退回执和下一项待批。宿主只向获授权的操作者显示 diff 和回执，原基线与诊断可能包含文件正文。

Workspace 用原发布回执中的 `file_version` 做比较后写入。还原的是原基线字节，成功产生新的文件版本。并发变更会导致版本冲突并保留后来写入的内容。拒绝、取消或冲突会停止后续文件，已成功回退的文件及回执保留。

退出 Local 装配时，先关闭 Engine，再调用 `await rollback.aclose()`，最后由宿主关闭 Workspace。续接同一回退 Run 时，用原基线、原诊断和原选择重建组件。

## Temporal 装配与恢复

原发布也可以来自 `await publication_engine.diagnostics(publication_run_id)`。注册同一个 `await rollback.tool_registry()` 与 `rollback.providers`，按 [Workspace Temporal 装配](workspace-writes.md) 使用原生 `TemporalRuntime`、`ToolExecutionOwner` 和持久 EffectJournal。回退使用自己的 Run ID 和 History。提交、审批、状态读取和取消使用现有异步命令，审阅调用 `rollback.preview(await engine.status(run_id))`。

同一 Scope 的命令登记 Workflow 会留在最初的任务队列。切换回退 Release 时，应持续轮询该队列，并让回退 Run 由对应的回退 Release 处理。

- 第一文件已确认、下一文件待批时，替换 Worker 续接原审批，前项回执与重复审批回执保持一致。
- 第一文件已回退、实际处理器结束已登记、Activity 返回丢失时，等待同一 Action 进入 `outcome_unknown`，再调用 `await engine.reconcile(run_id, action_id, query=True, command_id=...)`。原效果证据采纳后才显示下一项审批。
- 原执行停止或业务效果仍缺少可信证据时，按原核验流程保留义务。回退恢复继续使用同一任务队列、Release、Workspace 和效果日志。

## 验收

使用离线草稿夹具与真实 Workspace，覆盖 Local 和 Temporal 的部分发布、版本冲突、重复审批及取消。Temporal 使用本机服务和 PostgreSQL，分别终止待批窗口及已写入但结果未返回窗口的 Worker，验证原 Action、回执、文件与 History 回放。

~~~sh
python -m pytest -q tests/test_claude_file_rollback.py tests/test_claude_file_rollback_service.py
~~~

运行 Temporal 用例时设置 `RELF_CLAUDE_TEMPORAL_ADDRESS` 和 `RELF_CLAUDE_POSTGRES_DSN`。Ubuntu `remote-contracts` 使用独立候选和原门禁。
