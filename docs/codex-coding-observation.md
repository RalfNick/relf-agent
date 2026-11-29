# Codex Coding 进度与停止诊断

在包含本批改动的 SDK 中，Local Codex Coding 可以沿原 Run 查看进度、外层批准、已采纳的产物清单和停止证据。查询只读原 SQLite 与事件游标，支持在另一个进程观察或重连。[Local Coding 装配](local-coding-delegation.md)

```sh
relf --db .ralf/runs.sqlite coding-status RUN_ID
relf-watch-events --db .ralf/runs.sqlite --run-id RUN_ID --coding
relf-watch-events --db .ralf/runs.sqlite --run-id RUN_ID --coding --after-cursor TOKEN
```

SDK 可在原 `AgentRun` 上调用 `await run.coding_status()`。CLI 使用原 Local owner 作用域，`coding-status` 可在执行进程退出后直接读取，无需构造 Runner 或加载应用工厂。状态用于观察，业务提交、审批和取消仍走原入口。

- **进度。** `progress` 来自已记录的准备、Thread、Turn、停止或结果候选事实。`--coding` 只展示原 Action ID 和固定阶段名，省略原始命令、模型文本、请求参数和证据内容。保留最后消费的 `cursor_token` 后可用 `--after-cursor` 重连。过滤后的事件序号可能有空档，`--max-events` 约束扫描的原事件。可重复查询快照以取得当前状态。
- **变更预览。** 原 Action 采纳结果并确认环境封闭后，`changes` 提供相对文件名、大小和 SHA256，控制字符、隐藏段和越界形态等路径会被略去。产物清单表示 Runner 的最终文件集合，供有权访问该 Run 的操作者复核。文件正文、补丁、基线比较和应用变更另行处理。
- **停止。** `stop.state` 区分未开始、未确认和已封闭。`cancel_requested` 是原取消意图，`transport_closed=true` 表示当时观察到真实关闭。冷恢复确认原环境已封闭时，`transport_closed` 可以是 `null`。`error_code` 显示最近分类的 Runner 状态，冷核验可能把原拒绝更新为结果未知。业务效果仍由 `effect` 单独呈现，`unknown` 需核验原操作。

停止观察或关闭终端只结束当前订阅。要取消业务，依原运行配置提交显式 `relf cancel RUN_ID --command-id ID`。旧 Run 延用原发布配置、资源和回执，断线后先查同一 Run 和原资源证据。[原 Action 与恢复](../architecture/specs/delegated-coding-action-contract.md)

## 文件变更审批的已验证边界

本批用固定 Codex 0.144.4 的 `item/fileChange/requestApproval` 请求形态验证拒绝路径。原生 Profile 仍为 `approvalPolicy=never`。外层批准允许启动受限委托，来自原生连接的文件授权请求触发失败关闭。陌生 Turn、缺少时间戳、请求扩大可写目录、断线和迟到请求都不会产生原生回复，新连接也不会重发原 Thread／Turn。旧外层审批重试仍返回自身的原回执。

验证使用独立 stdio 协议夹具和本机进程，覆盖原生请求拒绝、取消后的封闭及安全视图。真实 Codex 模型、实际沙箱审批交互以及正向批准桥接分别验收。[Codex 固定版文件审批](https://github.com/openai/codex/blob/rust-v0.144.4/codex-rs/app-server/README.md#file-change-approvals) · [协议参数源码](https://github.com/openai/codex/blob/rust-v0.144.4/codex-rs/app-server-protocol/src/protocol/v2/item.rs#L1438)
