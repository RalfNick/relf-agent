# 持续 Workflow 消息消费

`WorkflowConsumerService` 复用原 `WorkflowMessageConsumer`、Broker
消费组、持久 Inbox 和 Local／Temporal 执行权威。每个服务限定同时跟踪
的投递数，Broker 原子限制整组新接收后的未确认数。已有审批或核验的
投递通过原 RunRef 观察，宿主接管时才沿原回执恢复。业务成功、物理
执行与效果责任均结算后才请求确认投递。

首轮 15 项基础场景通过。追加的失联投递场景复现了接管饥饿。当旧的
已跟踪条目优先进入领取范围时，其后的失联投递可以被挡住。内存及 Redis
适配器增加 `claim_excluding`，跳过这些 ID 后再领取至多可用槽位数。
新入队消息、失联投递和当前待审批投递可共享同一有界组。
[使用指南](../../docs/remote-handoff.md#持续消费消息)

## 验收

- 源码及隔离 wheel 各通过同一组 28 项，零失败和跳过。覆盖 SQLite 重开、
  持续到达、原审批、审批期间只观察、失败交接、确认超时和失联投递接管。
  Redis 单独核对字符串／字节客户端及接管数量上限。
- 本机 Redis 8.8.0、PostgreSQL 16.16 和 Temporal Server 1.32.0 组合中，
  替换消费者与 Worker 接管了原 Run。第一条待审批期间组容量受保护；
  两条投递各持久化一次，随后才被 Broker 确认。两次验收均关闭所建服务。
- temporalio 1.35.0 与 1.37.0 各回放同一批 64 份 History，包含本轮
  8 份新记录和上一轮 56 份写入恢复历史。逐份核对 SHA-256 和事件数。
- 隔离 wheel 为 `0.1.0a8+nodesessiondiag.20`，SHA-256 为
  `91bf98b85016b9f516c1680077fe08798f60ddcc334b9a3f93147154a719cda0`。
  526 个产品文件逐项相同，依赖检查和 checkout 外的文档示例通过。
  原普通、默认批量、记录流 Release 和 Coding Worker／History 指纹
  与上一诊断包一致。

诊断安装与回放日志在 `dist/framework-workflow-consumer-service-final/`，
真实服务和首轮基线位于 `dist/temporal-integration-20261126/` 下
的 `framework-workflow-consumer-service-*`。Ubuntu `remote-contracts`
及跨宿主生产部署保留独立验收。
