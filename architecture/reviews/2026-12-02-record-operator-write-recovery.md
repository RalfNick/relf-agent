# 多阶段记录流的 PostgreSQL 写入恢复

这次使用包含多阶段 Operator 的同一个诊断包 `0.1.0a8+nodesessiondiag.18`。
源码与包内 525 个产品文件在归一诊断版本号后逐项相同。wheel 的 SHA-256 为
`1d99359236d175a32ebb2a500ec704c9d31c06bc3e8f4dc71e7f231184898bfd`。

测试在任务自有的 Redis 8.8.0、PostgreSQL 16.16 与 Temporal Server 1.32.0 上
使用两个记录窗口，分别执行两个已有只读 Operator 节点。真实 PostgreSQL
Sink 按原 Scope、projection 和记录 ID 写入。首条写入在两个不同的边界
结束原 Worker 进程。替换进程使用同一 Release，恢复原 RunRef 与控制回执。

| 故障窗口 | 验证依据 |
| --- | --- |
| PostgreSQL 事务提交后、处理器结束凭据之前 | 替换 Worker 用原 Action 查询到已提交记录。业务效果获得确认，原处理器结束义务和父级额度仍保留。后续窗口未读取，取消保留原义务及已提交记录。 |
| 写入回执和处理器结束凭据就绪后、Activity 回包之前 | 替换 Worker 用原 Action 从原效果日志恢复回执，首个窗口结算。第二窗口使用 Redis 返回的原始来源绑定游标，随后通过独立审批完成。 |

两个用例同时核对 PostgreSQL 实际记录、查询和写入次数、Operator 调用
顺序，以及首条记录的 Action、尝试与效果键。重复批准和重复查询返回原
回执。已有结束凭据的场景从 PostgreSQL EffectJournal 恢复回执，其他
场景通过原 Sink 查询确认。见[操作与诊断](../../docs/record-streams.md#postgresql-已写入后的-worker-恢复)。

## 原始证据

- 源码与隔离 wheel 各 8 项真实服务用例通过，零失败和跳过。覆盖新故障
  窗口以及原 Redis 固定来源、PostgreSQL 去重、Profile 与原写入恢复。
  源码和隔离环境中的 Temporal 服务均已停止。
- temporalio 1.35.0 与 1.37.0 各通过同一批 56 份 History 的回放，逐份
  核对原始 SHA-256 与事件数。覆盖两个断点的根、窗口、Operator、Sink
  及原命令登记历史。

首轮新用例的两个失败保留。一个夹具把业务效果确认后的状态误写成固定
`waiting_reconciliation`，实际仍可能显示 `running` 并保留退出义务；
最终用原 Action 的回执、物理退出凭据与父级额度验证。另一夹具将 Redis
游标简写为 Stream ID，最终改为对照 Source 原返回的完整游标。

实际服务运行和首轮失败日志位于
`dist/temporal-integration-20261126/framework-operator-write-*`。隔离
测试载荷与双 SDK 日志放在 `dist/framework-record-operator-write-verification/`。
本次是本机组合验收，Ubuntu `remote-contracts` 及其他写入适配组合仍各自验收。
