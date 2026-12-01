# Temporal History 回放与冷审批修复

2026-11-26 已对原 SQLite Session 容量失败完成修复与定向复验。[后续容量修复](2026-11-26-temporal-session-capacity.md)

2026-11-11，以公开 main 的 096f554 为本地修复基线。该提交的 SDK、测试、依赖和 CI 配置与原失败运行的 f08104d 相同。原运行的 History 步骤为 392 通过、131 失败，其中 98 项报告 NondeterminismError。原失败日志保存在本地证据目录，GitHub 运行也保留原结果。[原 CI 任务](https://github.com/RalfNick/relf-agent/actions/runs/42593375883/job/129080103037)

## 同一份 History 的对照

用原取消与读完成用例生成真实的 30 事件 History。分别对 SDK 1.34.0 和 1.35.0 传入同一份原始字节、同一 Workflow ID 和同一源码。省略 Namespace 时，两版都在事件 26 缺少原 Signal 命令。指定原 Namespace default 后，两版都通过。用 SDK 1.35.0 生成的另一份 30 事件 History 重复四格对照，结果一致。

| 生成 History 的 SDK | SHA256 | 1.34.0 省略／指定原 Namespace | 1.35.0 省略／指定原 Namespace |
| --- | --- | --- | --- |
| 1.34.0 | 810c60ee4783a010a6d3c4f1df173457e82d03d4071ef74f0e71a79cd0035f93 | 失败／通过 | 失败／通过 |
| 1.35.0 | ae3573d45153b34f58b3a03dfb3fa800a4d52bb629a0ae19af302ae13d1f6653 | 失败／通过 | 失败／通过 |

原信号的 Namespace 校验在默认 Replayer Namespace 下拒绝了结束证明，导致应发给 Session 的唤醒信号缺失。修复覆盖 remote-contracts 中 46 个模块的 81 处回放调用，使用获取 History 的 Client Namespace。两份旧取消 History 和两份修复后的审批 History 在两版 SDK 上共回放 8 次，全部通过。

## Worker 夹具与冷审批

四个故障注入 Worker 夹具的覆盖方法转发原 dispatch_guard 和 on_end 参数。本地原失败 Worker 日志记录了 prepare_context 收到 dispatch_guard 时的 TypeError。修复后相关真实服务定向集 39 项通过。

两 Worker 冷恢复用例还复现了审批失败。Query 所在 Worker 已恢复模型结果和待审批 Action，Update 所在冷 Worker 先处理审批，再采纳同一 activation 中的 Activity 结果。两版 SDK 均记录了这条顺序。

客户端复用已有的授权状态查询。查询中实际存在同一 Action ID 和 digest 的待审批条目时，Update 外层携带 observed_pending_approval。Native Workflow 会等待目标审批状态恢复，然后执行原命令校验。目标仍为 ready 且未批准时继续等待，因此同轮前置工具的完成结果可以先恢复。审批内容、摘要与重复回执仍由原状态逻辑处理。缺省或 False 提示沿原路径。输入等待记录中的缺省字段不会触发审批等待。

## Host 路由的 Signal 转发

后续步骤的宿主预检和三种 Profile 恢复在回放之前失败。以未修改的 096f554 对照，SDK 1.35.0 和同一版本 Temporal Service 复现了预检与 Agent Profile 的原错误：Scoped 命令预留调用 Signal，HostedHandle 缺少该代理方法。现已与 Query 和 Update 一样，在发出 Signal 前检查原 Workflow 的 ID、队列、类型与 Namespace，并在返回前复核宿主。新增三项回归分别验证正确转发、未知队列拒绝及发送后的 Namespace 漂移。修复后四项真实服务用例按原期限通过。

## 本地验收

- 原远程数据适配器前置步骤，274 项通过，使用独立的 Redis、PostgreSQL 和 Qdrant。
- SDK 1.35.0 跑完原 History 步骤的全部 523 项，加上 28 项新增测试，共 551 项通过，用时 31 分 06 秒。原 45 分钟 job 配置、测试期限、命令和断言保留。步骤只增加新的回归模块。
- 该批次之后，冷审批提示增加了拒绝缺省 Action ID 和 digest 的匹配保护。两版 SDK 分别复验 30 项冷审批测试，覆盖这一回归以及真实两 Worker 单工具和双工具重启。Host Signal 变更后，部署命令和手动恢复传输的定向测试 72 项通过。
- 本轮的全量 History 步骤是在 macOS ARM64、Python 3.12.7、实际 Temporal CLI 1.9.1／Server 1.32.0 上运行。GitHub Actions 的 Ubuntu 整个 job 尚待复验。

## 后续源码与隔离安装步骤

- 受影响的后续源码模块与冷审批合跑共 228 项，206 通过、6 失败、16 跳过。跳过项需要单独的 RALF_TEST_NATIVE_REDIS_URL。四项 Host 错误均由 Signal 转发修复后的真实服务复验覆盖。顺序 Workflow 的 FileArtifact 用例在 History 通过后，于停止 Worker 后等待 Context 结束回执超时。
- 使用本轮源码构建测试 wheel，并在仓库外安装。wheel SHA256 为 9bb42fe0ed067721eacc8c6ba55bc71c428e64883e8d75dda8d6ba5636cc7be1，451 个产品文件与源码逐字节一致。该 wheel 用于验证，原发布制品继续保留。
- 隔离安装批次 56 通过、3 失败。两项 Artifact 失败和一项模型 History Worker 退出失败均为 CloseIncomplete，发生在夹具先停止 Worker、再查询 Context 结束回执时。两个夹具调整为先按原期限收齐回执、再停止 Worker。隔离环境复验 Artifact 全矩阵 13 项和原模型 History 强制中断恢复单例均通过，原断言及关闭期限保留。
- SQLite 外置 Session 的 129 轮容量用例仍需处理。批量和独立复验都在进入回放前失败。两次终止事件分别出现在 52,505,510 和 52,897,330 字节的 History，终止原因均为 `Workflow history size exceeds limit.`，发出者为 `history-service`。测试的 15 秒状态观察期限、420 秒外层期限与服务上限保持原值。
- 未修改的原失败运行源码 f08104d 用同一 SDK、服务及原期限复现相同终止事件，History 达到 52,652,395 字节。这项容量失败继续保留，作为 GitHub Actions 整个 job 的待处理项。
- 原始 GitHub 失败日志、同字节回放对照、两轮源码和隔离安装结果以及容量终止事件均保存在本地证据目录。Ruff 0.17.4 检查、格式和 Git 空白检查通过。
