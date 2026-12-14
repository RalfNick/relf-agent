# Workflow 消费接管后的旧投递保护

同一消息从消费者 A 交给 B，再由名为 A 的消费者领取后，旧
`Delivery` 曾经可以确认新领取的消息。普通接收和有界接收在内存与
真实 Redis 上均复现，四项回归分别记录了旧确认返回 1。

内存和 Redis 现在校验当前领取代次。Redis 的接管脚本在同一次原子
操作中读取 `XCLAIM` 后 PEL 的投递计数，确认前同时验证消费者与
投递计数。续租使用 `JUSTID` 刷新空闲时间，保留本次代次。重复领取
会取得新代次，原消息、Inbox 回执及 RunRef 继续使用原身份。
[Redis XCLAIM](https://redis.io/docs/latest/commands/xclaim/) ·
[Redis XPENDING](https://redis.io/docs/latest/commands/xpending/)

SQLite 重开测试用原回执接回待审批 Run。审批后，旧投递可以观察到
成功终态，确认返回 false。新投递确认成功，业务只写入一次。

## 验收

- 四项复现修复后通过，覆盖普通接收、有界接收、同名重复领取和旧
  确认／续租。首轮在沙箱内无法建立 Redis Unix 套接字，失败原样保留。
  允许本机临时 Redis 后，同一未修源码复现四项断言失败。
- 源码和隔离 wheel 各通过同一组 92 项测试，零失败与跳过。测试
  使用本机 Redis 8.8.0、PostgreSQL 16.16、Temporal Server 1.32.0
  和 SDK 1.37.0，覆盖消费、故障转移、持久回执与分窗写入恢复。
- Temporal SDK 1.35.0 和 1.37.0 通过同一批 32 份 History 回放，
  包括本轮 12 份和此前 20 份。两组逐份核对 SHA-256 和事件数。
- 隔离 wheel 为 `0.1.0a8+nodesessiondiag.24`，SHA-256 为
  `fc5068897e2395aa9abf1ed1503106acbdae51ef4a0becf121c5b782ffb5c338`。
  526 个产品文件经诊断版本号归一后与工作区逐项一致。依赖与 CLI
  启动检查通过。`.23` 首次诊断构建的元数据与导入版本不同，保留
  该包与测试证据，`.24` 使用一致版本重新构建验证。
- 原统一候选四份 wheel／sdist 的 SHA-256 复核通过。

证据在 `dist/framework-workflow-lease-fencing-verified/` 与
`dist/temporal-integration-20261126/framework-workflow-lease-fencing-*`。
跨宿主部署与 Ubuntu `remote-contracts` 仍按独立门禁验收。
[部署与升级说明](../../docs/remote-handoff.md#观察期间维持投递所有权)
