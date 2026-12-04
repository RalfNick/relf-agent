# HTTP 嵌套审批和核验查询

`A2AClient.get_pending_controls(root_task_id)` 通过现有 HTTP Run 控制配置提供
只读查询。应用从根 Task 取得原所有者、Action ID 和摘要，然后对该所有者调用
现有审批或核验方法。原 Task 负责呈现审批内容。HTTP 查询只返回目标身份。
[接入方式](../../docs/http-run-controls.md#find-the-owner-of-a-nested-control)

服务复用具备 Scope 校验和边界限制的原父子遍历。Local 检查持久父子关系，
Temporal 检查 Workflow 意图、子 Run 身份和原 Release。查询以叶状态为准，
停止分支撤下审批，未知工具效果仍可核验。控制命令保持原回执和原根唤醒语义。

| 验证 | 结果 |
| --- | --- |
| 源码、隔离 wheel | 相同 123 项分别通过，错误和跳过均为零；Temporal Server 1.32.0、Python SDK 1.37.0 |
| Local HTTP 进程重启 | 嵌套审批与提交后回执丢失两种场景，分别在不同进程恢复，重复命令取回原回执，业务各写一次 |
| Temporal Worker 替换 | 经现有 A2A JSON-RPC 查询并审批原子 Task；替换前后目标相同，原工具执行一次，三份父子 History 回放通过 |
| 跨版本回放 | 上述同一批三份 History 在隔离 wheel 的 SDK 1.35.0 和 1.37.0 均通过 |
| Scope 和协议 | 两个有效 Scope 的只读隔离、停机与取消、禁用开关、错误字段和重复目标拒绝 |

隔离 wheel 为 `0.1.0a8+unified.20261201.1.a2atargetdiag`，SHA-256 为
`a3cd37c867e66bbfa2be81c02c2c1f54ad649c986b42a1319136094ba98fbff5`。
513 份 Python 产品文件与源码逐字节一致。早期夹具错误将父 Task 的
`outcome_unknown` 当成叶状态 `waiting_reconciliation`。隔离首轮的 119 项通过
及四项子进程启动失败均已保留。四项来自子进程缺少测试夹具的 `pytest`，
补齐测试环境后用原 wheel 与原期限整组复验。两个冻结批次共八份原制品
均通过原摘要校验。
