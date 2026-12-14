# Local Codex 文件变更审批

在当前维护源码中，可信宿主可为 Local Coding 工具显式注册 `CodexFileApprovalRunner`。Runner 沿用原连接配置、认证、容器隔离、日志和退役流程。外层 Tool Action 先经过原审批。Codex 0.144.4 发出合规的文件变更请求后，同一个 Action 再登记独立的文件审批目标。

## 装配与审批

将已有 Local Connected Coding 装配中的 Runner 换成下面的类，用新配置提交新的 Run。模型连接、Runner 根目录、SQLite RunnerJournal、Docker 可执行文件和 Unix Socket 仍按原配置准备。Journal 和 Runner 继续由原装配拥有与关闭。[Connected Coding 装配](codex-model-connection.md)

```python
from relf_agent.codex_file_approval_runner import CodexFileApprovalRunner
from relf_agent.delegated_coding import register_coding_tool

runner = CodexFileApprovalRunner(
    runner_root,
    journal=runner_journal,
    docker_executable=docker_executable,
    docker_host=docker_host,
    connection=connection,
)
register_coding_tool(tools, runner)
```

在持有原执行权的宿主中，通过 `AgentRun.wait()` 或 `pending()` 找到 `kind == "coding_file_approval"` 的待办。应用把文件路径、操作及期限呈给已获授权的操作员，收到决定后调用同一个 `AgentRun`：

```python
receipt = await run.approve(
    pending["action_id"],
    pending["digest"],
    command_id=operator_command_id,
    approved=operator_decision,
)
```

相同命令 ID 与相同决定取回原回执。上层 Action 与原生文件请求各有自己的摘要。跨进程可用 `relf coding-status RUN_ID` 读安全视图，或用 `relf-watch-events --coding` 沿原游标续读。审批提交到仍在持有原连接的应用宿主。独立 CLI 只读观察，无需取得 Local Coordinator。

## 审批范围与恢复

- 每个 Action 接受一个原生文件审批请求。只接受隔离工作区根目录内、文件名受限的普通文件增加、更新和删除，最多 16 个目标。移动、隐藏文件、别名、`grantRoot` 和其他原生授权请求触发停止及核验。安全视图只公开相对路径、操作、摘要和期限，原生请求 ID、理由和补丁正文留在短暂的连接内存。
- 该模式只接管 Codex 实际发出的文件审批。原生权限允许直接执行的工作区修改仍按固定 Codex Profile 处理。一次 `accept` 或 `decline` 仅回复此请求，文件变更批准没有会话级授权或向宿主仓库发布的能力。
- RELF 先持久登记决定，发送前再次确认原 Scope、Release、Action、文件提案、连接、期限及取消意图，然后持久化单次发送许可。`submitted` 表示本地写入原连接。业务结果仍须经过原效果提交和停止验证。
- 观察者可断开后接回同一 Run。原生连接关闭、请求解决或替换、超时或业务取消会使该请求失去发送资格。冷恢复可读取原决定和回执，并沿原执行记录核验停止与未知效果。发送许可已经消耗、退出前未能证明本地提交时，视图报告 `delivery_unknown`。

本批通过固定协议 stdio 夹具验证，覆盖批准、拒绝、重复命令、游标续读、取消和断线前已登记批准。实际 Codex 模型与实际容器环境的审批触发及闭环仍待验证。Temporal 为独立执行后端，本批能力登记为 Local。 [Codex 0.144.4 文件变更协议](https://github.com/openai/codex/blob/rust-v0.144.4/codex-rs/app-server/README.md#file-change-approvals)
