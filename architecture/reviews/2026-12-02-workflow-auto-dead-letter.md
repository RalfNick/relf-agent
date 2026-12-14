# 持续消费的自动失败转移

`WorkflowConsumerService` 可显式配置 `dead_letter_topic` 和
`dead_letter_outbox`，复用原失败信封、Inbox 回执、持久 Outbox 和
源确认。原 Run 失败或取消后，执行权威确认其效果与退出责任已结算，
消费者才发布失败信封。源投递确认时依然检查 Broker 归属。
目标主题记录保留原业务输入、终态与 RunRef，以供审阅和受控重放。
[配置](../../docs/remote-handoff.md#在持续消费中自动转移)

默认模式保留 `needs_attention`。启用自动转移时，尚有退出或核验义务的
任务继续占有其原投递。结算完成后才可转移。失败转移时发生发布或确认
异常，服务报告错误，替换服务通过相同 Outbox 与原 Broker 状态恢复。

## 验收

- 源码和隔离 wheel 各 38 项通过，零失败与跳过。新增夹具覆盖发布回包
  丢失、源确认回包丢失、取消后效果未确认、SQLite 重开和配置校验。
  只有原失败信封参与本次 Outbox 处理。
- 在本机 Redis 8.8.0、PostgreSQL 16.16 和 Temporal Server 1.32.0
  上，服务在消费及 Worker 替换后处理三条实际投递。中间的拒绝只产生
  一份失败信封及持久发布回执，另外两条各写一行并被确认。两次验收
  均停止所建服务。
- temporalio 1.35.0 与 1.37.0 均通过同一批 20 份 History 的回放，
  包括本轮 12 份及上一轮 8 份。两组逐份核对 SHA-256 和事件数。
- 隔离 wheel 为 `0.1.0a8+nodesessiondiag.22`，SHA-256 为
  `9c8c735fb57e6525627fdc3af9910ad4cc5bc49721f729ff42f52362d387bfc5`。
  526 个产品文件在归一诊断版本号后逐项一致，依赖检查通过。普通、
  默认批量、记录流 Release 和 Coding Worker／History 指纹一致。

隔离安装、真实服务与回放日志位于
`dist/framework-workflow-auto-dead-letter-final/` 和
`dist/temporal-integration-20261126/framework-workflow-auto-dead-letter-*`。
跨宿主生产部署与 Ubuntu `remote-contracts` 仍按各自门禁验收。
