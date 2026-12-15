---
title: 审批与恢复
description: 检查原操作、保存人工决定，并根据真实业务证据恢复原 Run。
locale: zh
slug: recovery
sources: [docs/recovery-guide.md, docs/getting-started.md, docs/concepts.md, docs/agent-api.md, docs/managed-async-nodes.md, docs/temporal-managed-nodes.md, docs/local-documents-assistant.md, docs/close-diagnostics.md, docs/static-workflows.md, docs/session-api.md, docs/temporal-execution.md, docs/temporal-agent-api.md]
---

## 先观察原任务

以下命令在快速开始生成的项目根目录执行。保留原数据库、Scope、工厂与组件身份，把占位符替换为实际值：

```bash
relf --db .ralf/runs.sqlite --factory agent_app.runtime:create_engine --format text inspect RUN_ID
relf --db .ralf/runs.sqlite events RUN_ID --after 0 --limit 100
```

`inspect`、`status`、`events` 使用只读 SQLite，当前观察默认本地 Scope。查询不会重新调度任务；CLI 返回成功也不表示 Run 已完成。

| 状态 | 下一步 |
| --- | --- |
| `waiting_approval` | 核对工具、参数与操作摘要，批准或拒绝，再恢复 |
| `waiting_input` | 检查原问题／Schema／摘要，向问题所属 Run 回复，再恢复；见[持久输入](/zh/docs/user-input/) |
| `waiting_reconciliation` | 核验已派发操作的真实效果，无法确认就保持等待 |
| `queued` / `running` | 确认原执行者已停止，使用原工厂恢复；活跃租约会阻止接管 |
| `succeeded` / `failed` / `cancelled` | 查看是否仍有未知效果；终态不等于外部效果全部确定 |

## 审批绑定到原操作

进程可以在等待审批时正常关闭。新进程加载同一工厂，对原 Action 与原操作摘要作出决定：

```bash
relf --db .ralf/runs.sqlite --factory agent_app.runtime:create_engine approve RUN_ID ACTION_ID --digest OPERATION_DIGEST --command-id approve-001
relf --db .ralf/runs.sqlite --factory agent_app.runtime:create_engine --format text resume RUN_ID
```

拒绝时在批准命令中加 `--reject`，并使用该决定自己的 `command_id`。摘要取自原 pending；批准回执表示决定已保存，恢复后才确认实际业务结果。

同一命令与相同请求可以找回原回执。网络结果不确定时重用原命令，不要直接创建新的业务写入。

## 进程重启后继续

恢复使用原数据库与匹配的配置身份。已完整接收并耐久保存的模型响应、工具观察与节点结果，会按各自的采纳边界继续。

这与“所有外部请求都不会重试”不同。模型尝试的响应若尚未被耐久收到，后续恢复仍可能创建新尝试，并产生新的供应商用量。先查看 Action 和事件，区分已保存的证据与未知结果。

`definition_mismatch` 表示当前配置或实现与原 Run 不匹配。恢复原版本与配置，而不是改默认别名去覆盖历史身份。各历史执行协议也不保证任意旧 Run 都能由当前内核续跑。

## 从检查点开启独立分支

原任务中断时，继续使用原 Run。想从一个已结算的图检查点尝试另一条路径时，对已连接的源 Run 调用 `fork_from_checkpoint(...)`。分支复用检查点已采纳的结果。分支有独立的 Run、额度、Action 和审批。源 Run 的历史和已发生的写入保留。Local Session 分支需要同一 SQLite 执行库和新的 Session ID；Temporal 按对应的 scoped／公共部署协议与发布配置启用。先读[静态图检查点](repo:docs/static-workflows.md#在-local-和-temporal-从检查点启动独立-run)和[Session 分支条件](repo:docs/session-api.md#从-local-session-turn-的检查点建立分支)。

## 未知写效果先核验

超时不证明远端没有执行。写效果不明确时，使用原 `effect_key` 查询业务系统。

- 默认 Python 执行器可以调用注册的 `reconciler(arguments, context)`，返回已确认的业务 JSON；无法确认返回 `None`。
- 核验不得隐式重新执行写操作。“没查到”不自动等于“可以重写”。
- CLI 当前没有通用 `reconcile` 子命令；人工补交真实证据使用 SDK。

```python
import asyncio
from agent_app.runtime import create_engine

with create_engine(".ralf/runs.sqlite") as engine:
    # confirmed_result must come from the real business system.
    confirmed_result = {"receipt_id": "ACTUAL_RECEIPT", "applied": True}
    engine.reconcile(
        "RUN_ID", "ACTION_ID", confirmed_result,
        command_id="reconcile-001",
    )
    print(asyncio.run(engine.drive("RUN_ID")))
```

上面是操作模板。替换 Run、Action 和已核验的实际结果，不能把占位数据作为业务证据。无法确认时保持等待。框架不承诺跨系统 exactly-once。

### Temporal 写入期间更换 Worker

在[固定源码](/zh/docs/installation/#安装固定源码)中，先按原 Run、Action 和 `effect_key` 找到对应的执行器与效果日志（EffectJournal）。不要把同一笔写入作为新任务重新提交。

1. **写入有回执。** 若执行器在写入期间发生变化，原日志仍有效时，已完成写入的回执可保留在原意图下。恢复原发布和队列对应的 Worker。仅缺日志确认（ACK）时，修复日志连接后执行 `await engine.drive(run_id)`。
2. **结果仍未知。** 日志注册变化或证据不足时，保留未知状态。恢复匹配的 Worker 后，用原 `effect_key` 向业务系统核验。底层 TemporalEngine 的 `reconcile(..., query=True)` 用于查证未知效果。无法核实时继续保留原记录。
3. **上下文读取超时。** 仅独立 Run 为指定 Artifact 资源准备上下文时，符合条件的规划读取可重试一次。History 必须先确认原读取未获准或已实际结束。此规则不覆盖 Session Turn、摘要模型调用和 Artifact 写入。

参阅[外部写入协议](repo:docs/temporal-execution.md#external-effects)和[运行配置](/zh/docs/operations/)。

## 取消与关闭

```bash
relf --db .ralf/runs.sqlite --factory agent_app.runtime:create_engine cancel RUN_ID --command-id cancel-001
```

取消停止后续调度，不撤销已经发出的业务操作。应用关闭前完成或取消并等待自己的驱动任务，等待真实线程调用结束，再关闭 Engine。不要删除租约或数据库来绕过仍然活跃的执行者。

## 按现象定位下一步

| 现象 | 先确认什么 | 下一步 |
| --- | --- | --- |
| `idempotency_conflict` | 是否复用 ID 却改变输入、定义、预算或审批决定 | 回到原请求；新意图使用新 ID |
| `definition_mismatch` | 原工厂、工具、模型、Profile 或数据身份是否改变 | 恢复原版本与配置，保留执行记录 |
| `session_busy` | 哪一轮仍占用会话 | 找到 `SessionBusy.run_ref`，处理原 Turn 并等待空闲 |
| `coordinator_busy` | 是否有同库 Engine 或实际调用仍存活 | 检查原宿主和处理器，完成正常关闭 |
| `close_incomplete` | 哪个工具、线程、连接或效果仍未收尾 | 排除故障后重试原对象的关闭，不强删租约 |
| RAG 更新后仍返回旧答案 | 是否重复原查询命令 | 原结果保持；新查询使用新命令 ID |

记录原 Run／Action、状态、事件游标、非秘密配置版本与错误码，便于重现同一个故障窗口。诊断资料不应包含密钥或敏感业务正文。

完整状态、备份与故障窗口处理见仓库[恢复指南](repo:docs/recovery-guide.md)。多轮会话详见[会话、记忆与 RAG](/zh/docs/sessions-memory/)，配置与后端选择见[运行与部署](/zh/docs/operations/)。

回复回执只记录回答，不表示业务完成。子任务的问题应从 pending 记录定位实际所属 Run；不要通过新建 Run 或 Session Turn 回答。控制返回值见 [API 与 CLI 参考](/zh/docs/api-reference/)，回归检查见[测试与评估](/zh/docs/testing/)。


## 观察断开与关闭未完成

断开的 UI／订阅可在原 Runtime 下 attach 原 RunRef，再从最后已交付 EventCursor 新建订阅；attach／订阅不自动推进排队或暂停的 Run。`read_timeout` 是单次读取期限，`wait_timeout` 是观察期限，均不证明业务未执行。显示流的 `gap` 或结束标记也不能代替原写效果核验。

`CloseIncomplete` 或取消关闭等待后，保留原 Runtime／资源并重试 `aclose()`；真实关闭一旦开始就不再接收新任务。仅参数／来源预检被拒绝时入口仍开放。线程、客户端或远端效果尚未结束前不要删除租约、强制关库或用新配置接管。操作例子见[运行与部署](/zh/docs/operations/)。


CLI 在业务命令后检查同步关闭的完成证据；关闭失败或非 None 返回会以退出码 2 报错，不能据此断言原提交未发生。先只读检查原 Run／回执，修复工厂并确认原实际调用已结束，再以同 ID、同输入／定义／预算找回原请求。

## 异步节点与安全审批预览

受管理 executor 节点仍恢复原 Action 和效果证据。输出 Schema 失败可能发生在真实回执与额度结算已保存之后；这不授权重新执行业务写入。`queryable_write` 无证据时保留核验等待，`idempotent_write` 仍依赖下游实际去重。详见[节点恢复](repo:docs/managed-async-nodes.md)。

新的默认 Temporal owner 遇到明确的未启动容量拒绝时，由原 History 等待并推进同一 Action。检查 `node_capacity_waiting`、原子 Run、Journal、ACK 和实际处理器退出证据。只有原 History 能识别可等待的拒绝，超时或未知结果按原控制协议处理。关闭未完成时，按 `CloseIncomplete.diagnostics` 保留原实例并重试关闭。详见[容量协议](repo:docs/temporal-managed-nodes.md)及[关闭诊断](repo:docs/close-diagnostics.md)。

本地文档助手等人工终端预览将 ANSI／OSC 和 Unicode 格式控制显示为可见转义，批准仍绑定原始正文、路径和摘要；不要把屏幕转义文字作为替代正文提交。独立 approve 只保存决定，实际文件应在恢复原任务后核对。见[本地资料助手](repo:docs/local-documents-assistant.md)。
