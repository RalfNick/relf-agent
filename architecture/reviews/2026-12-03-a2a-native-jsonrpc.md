# A2A 1.0 原生 JSON-RPC 接入

`enable_v1_jsonrpc` 开启后，同一地址通过 `A2A-Version` 协商 0.3
或 1.0。1.0 Agent Card 发布两个 versioned interface，1.0 在前。
原生方法由协议层转换后交给原 Scope、Inbox、Task 和 Local／Temporal
执行权威。该路径沿用全局请求体、响应和观察期限，也沿用原控制、恢复及
审计回执。[协议规范](https://github.com/a2aproject/A2A/blob/main/docs/specification.md#9-json-rpc-protocol-binding)

1.0 `SendMessage` 默认等待任务完成或进入需要外部输入的状态，
`returnImmediately` 仅控制观察方式。断开观察后可用原 Task ID 查询或
续接。独立取消使用原 Task 的稳定控制命令，闭合后重复取消返回原 Task。
`SubscribeToTask` 使用 1.0 envelope，终态用 `GetTask` 读取。0.3
继续按既有周期与规范使用原窄接口。

## 验证证据

- 原工作树的四个原生 SDK 场景在构造阶段报告缺少公开开关。
  首次运行中，取消用例在故意阻塞的 Provider 尚未释放时等待终态并超时。
  复验检查取消中状态与仍在执行的处理器，释放后再等待终态。原日志
  `red.log` 和 `green-initial.log` 保留。
- Python `a2a-sdk==1.4.0` 以独立进程从 Agent Card 协商。四项用例
  验证 PascalCase RPC 及 1.0 请求头，覆盖流式提交、断线续接、产物、
  重复提交、类型化错误、阻塞与立即返回、重复取消及实际结束后的终态。
  官方 0.3.26 也通过开启 1.0 的宿主接入，1.4.0 的 0.3 兼容路线独立复验。
  [SDK 1.4.0](https://pypi.org/project/a2a-sdk/1.4.0/)
- 两个版本用相同的规范化请求可找回单个 Inbox 回执和 Run。版本不匹配、
  租户覆盖、未认证和未开启的流在接纳前被拒绝。
- 从诊断包启动的 0.3 与 1.0 Temporal／PostgreSQL 双宿主用例各通过 1 项。
  每项续接原待审批 Task，沿原回执完成审批并只写入一次业务效果，续读
  23 条提交事件，完成根 Run 退休及 Run／Registry History 回放。
  本机测试服务和 Worker 均已停止。
- `0.1.0a8+nodesessiondiag.102` wheel 的 SHA-256 为
  `27ef539f9dcd42c0ab72c4388635b58087ec9c23c364ab43b5b4a6fb82ce97f1`。
  559 个 Python 模块的源码、wheel 和安装目录逐字节一致。上一轮 .101
  wheel 与四份原统一候选制品保留原哈希。
- 同包选定回归 186 项通过、18 项按环境配置跳过。组内未执行两项自行
  构建安装包的 starter 测试。真实服务结果见上述独立用例。

日志和安装产物保存在工作树同级的 `framework-a2a-native/`。后续
[Local Task 列表验收](2026-12-03-a2a-task-list.md)有独立记录。完整消息历史、
通用上下文续接、Push、扩展卡片、REST／gRPC 及 Ubuntu
`remote-contracts` 仍需单独交付或验收。

[接入说明](../../docs/http-events.md#use-native-a2a-10-json-rpc)
