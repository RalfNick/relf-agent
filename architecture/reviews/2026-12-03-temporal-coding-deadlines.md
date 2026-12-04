# Temporal scoped 独立 Coding Run 的绝对期限

原生 Agent 和顺序 Workflow 在 scoped Coding binding 22 下通过 Agent Facade 传入
`deadline_at`。UTC 截止秒记入原命令请求。原 History 负责到期，使用调用期限与
宿主期限中的较早值。已受理的重试继续取回原 Run 和回执。[使用说明](../../docs/temporal-coding.md#为-scoped-coding-run-设置绝对期限)

期限启动沿用 `ralf.temporal.run.v1`，保持 Coding 阶段、停止与结束回执各自
校验的原 Workflow 类型。新版 Worker 识别独立的启动载荷，该载荷省略旧 Worker
读取的顶层 `request`。旧 Worker 无法派发任务。同一 Workflow ID 可以由升级后的
Worker 接管。未指定期限的调用继续走原类的启动及执行方法。

已有 Action 到期后进入原 Coding 停止流程。工作状态保持 `cancelling`，直到
原生停止围栏与实际调用结束证据入 History。未知效果继续占用额度并可用原核验
流程结算。到期后原审批被拒绝，原停止和核验仍可推进。

## 失败与取证

- `.95` 安装包明确拒绝调用方为 scoped Coding 指定期限，原基线失败保留。
- 旧 Worker 如期拒绝读取新启动载荷。在同进程模拟旧 Worker 时，SDK 延迟回收一条
  初始化协程并在后续测试报告告警。将这个预期失败移到独立 Worker 进程复验，保留
  原日志，整个新版用例仍使用 `-W error`。
- 停止故障夹具使原生停止在到期时暂时无法确认。核对原 Action、已存在的 native
  请求计数、原生 stop receipt 与实际结束 receipt，再移除故障并恢复同一 Run。

## 本机验收

- 诊断 wheel 为 `0.1.0a8+nodesessiondiag.96`，SHA-256 为
  `6afad497c9ea526b6b5906ab6c53cb33036c0d8880fd929b34927703f064c75a`。
  源码、wheel、安装的 556 个产品模块一致，CLI 帮助通过。
- 同一包在 SDK 1.35.0 与 1.37.0 上分别通过 6 项本机 Temporal／PostgreSQL 回归，
  包括过期 Agent 和顺序零派发、原生停止故障、旧 Worker 后续接管、待审批 Worker
  更换和普通执行。Runner 使用确定性本机夹具。
- 两版 SDK 用同一包逐份回放同一批 338 份 History，SHA-256 和回放结果一致。
  其中 325 份来自原基线，另外 13 份为本轮 Coding，含 `.95` 生成的未指定期限
  回归 History。临时 Temporal 与 PostgreSQL 已关闭。
- 隔离安装回归为 315 项通过，42 项按服务条件跳过。271 个原 Coding Callable
  指纹、`.95` 及四份冻结统一候选制品通过核对。

本轮覆盖独立 scoped Coding Run。scoped Coding 组合随后单独验证。
[组合验收记录](2026-12-03-temporal-coding-tree-deadlines.md)
公共部署、Session Turn 及 Ubuntu remote-contracts 继续独立验收。
