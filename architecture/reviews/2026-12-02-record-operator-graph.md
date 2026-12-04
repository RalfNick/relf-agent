# 记录流多阶段 Operator

单条记录可通过 `RecordStreamPolicy(operator_graphs=True)` 交给现有
`GraphWorkflowSpec`。图中的只读 executor 使用各自的配置、绑定和 Schema。
其输出直接绑定原记录 ID，再将转换后的值交给原 Sink。页级检查点依赖
既有 Sink 回执和结算，图阶段继续使用原节点 Action。无须额外的执行器
或恢复存储。[用法](../../docs/record-streams.md#每条记录使用多阶段-operator)

装配与执行权威会检查执行器类别、原 ID 绑定、合计子额度及页、窗口和
阶段组合的 Run 树上限。通过 SDK 或 Profile 启用该能力后得到独立
Release。已有单节点策略、普通 Temporal Release、默认批量 Release 和
Coding 的完整 Worker／纯 History 指纹与上一诊断包一致。旧任务继续由
匹配的 Release 和 Worker 接受。

## 验收

- 源码与隔离 wheel 同 88 个定向用例，各 73 通过、15 条件跳过。覆盖本机
  Redis 固定游标、带窗口的 SQLite 审批恢复和阶段额度、序列化定义
  边界、分区／续接／调度回归。隔离 wheel 另从 checkout 外直接执行文档
  示例，完成一页处理。
- 源码与隔离 wheel 各 3 项真实本机 Temporal 场景通过。两阶段只读图完成
  后，原 Sink 审批在 Worker 更换后可继续，两个阶段各运行一次。
  既有单节点流的继续及取消也各通过，服务及守护进程正常退出。
- temporalio 1.35.0 与 1.37.0 分别回放同一批 79 份 History，含两轮
  多阶段流的根与原 Sink 历史。原始 SHA-256 与事件数逐份相同。
- 诊断 wheel 为 `0.1.0a8+nodesessiondiag.18`，SHA-256 为
  `1d99359236d175a32ebb2a500ec704c9d31c06bc3e8f4dc71e7f231184898bfd`。
  525 个包文件与构建输入逐项相同，`pip check` 通过。两组共八份冻结
  原制品通过原 SHA-256 核对。

首轮 SQLite 夹具在上一窗口结束与下一窗口派发之间读取待审批列表，
改用原有的待审批条件观察。首轮 Temporal 夹具在只读场景误注册了一个
用于负向测试的写执行器，因缺少 EffectJournal 被正确拒绝；仅在负向用例
注册后同组通过。首轮 Redis 测试因宿主沙箱禁止 Unix socket 绑定产生
两项夹具错误，使用隔离本机 socket 重验通过。原日志保存在
`dist/framework-record-operator-graph-final/` 和
`dist/temporal-integration-20261126/framework-record-operator-graph-source/`。
最终隔离与回放证据位于 `dist/framework-record-operator-graph-release/`
及相应 Temporal 测试目录。

本轮实际服务使用只读 Sink，验收范围为本地编排与恢复契约。外部写入、
非固定分区和长期推送链路分别验收。
