# 等待实际控制项

写入补偿对照首轮中，原子审批已受理，但父 Run 仍保留上一次持久化的暂停状态。
此时 `wait()` 如实返回父状态，随后的 `pending()` 可以为空。需要呈现下一步
操作的应用可以使用 `AgentRun.wait_for_control()`。它沿现有权限和子 Run
身份校验查询实际审批、澄清和工具核验目标，并把原所有者、控制 ID 和摘要放在
`ControlWaitResult.controls` 中。终态和观察超时返回空控制列表。
[SDK 用法](../../docs/agent-api.md#wait-controls-and-reconnect)

Local 从 SQLite 原 Run 查找目标，Temporal 从原父子 History 查找目标。
等待期间不提交命令，原命令继续校验目标并返回持久回执。终态后的迟到核验
证据仍可通过 `pending()` 检查。Temporal 零超时读取最近一次已验证的
快照，查询控制所有者需要正的观察预算。

| 验证 | 结果 |
| --- | --- |
| 回归，源码与隔离 wheel | 各 87 项通过，警告按错误处理；使用 Python 3.12.7、Temporal Server 1.32.0 和 Python SDK 1.37.0 |
| 跨 Worker 和客户端重连 | Team 原子 Run 恢复同一审批；覆盖重复审批、终态返回和一次业务写入 |
| 同一批 History 回放 | 10 份父子 History 在隔离 wheel 的 SDK 1.35.0、1.37.0 均通过 |
| 补偿应用接入 | 在临时副本中用一次 `wait_for_control()` 替换调用方轮询，五个 RELF 场景全部通过 |
| 原制品 | 统一候选和首轮冻结的 8 份制品均通过原 SHA-256 校验 |

Local 回归在重开 SQLite 后直接登记原子审批，保持父 Run 暂停以固定复现窗口。
等待取消保持父、子和业务账本原样；显式恢复后返回下一项审批，最终仅发生
两次已批准的写入。Temporal 使用固定状态夹具复现同一窗口，并验证阻塞查询
超时、取消、待核验目标及终态。运行中的父 Run 也能观察子澄清，Codex
文件变更等待返回原文件审批。

诊断 wheel 为 `0.1.0a8+unified.20261201.1.controlwaitdiag`，SHA-256 为
`568222d27d5ddc44e54481a24d669ab622f39041e1b69f1027ab58b0ac361465`。
本地保留实现前的三项失败、测试夹具异常导出名导致的一项失败，以及首次服务
启动时缺少可选 History 捕获插件的记录。最终测试直接保存原 History 并回放。
原补偿对照及输入校验保留；本批服务结果来自本机回环。
