# 原生 Session 图片 Turn 验收

Local 与普通 Temporal Session 接收既有 `VisionInput`。图片与提示共同参与原 Turn 和命令身份，实际模型派发沿用既有原生图片编码。Session 的后续文字历史仍记录提示与已采纳结果。图片随原执行请求持久化。

- 原生 Agent 的首次模型请求和审批恢复后的请求使用同一图片。SQLite 重开及本机 Temporal Worker 替换后均可附着原 Session 与原 Run，重复提交和批准返回相同回执。换图重提同一命令产生冲突，工具只执行一次。
- 后续文字 Turn 能读到之前的提示和已采纳结果。历史上下文带入文字，图片仍由原 Run 保留。复合编排的带图 Turn 显式拒绝。
- 用上一批隔离 wheel 启动旧 Worker。它正常处理文字 Turn，并拒绝新图片 Update，原 Session History 没有图片 Update 的采纳记录。切换 Worker 后，同一个图片命令继续执行。源码和最终隔离 wheel 都通过这项原 Session 升级演练。
- 首轮扩大测试 184 项通过、1 项失败，失败来自 Temporal 测试夹具的局部变量遮蔽。另一个组合测试命令误用了外层项目 pytest 配置，随后把旧版切换验证放到独立目录运行。原失败记录保留。

本机 Temporal 使用 Server 1.32.0 和 SDK 1.37.0。源码和隔离安装各通过同组 175 项，无跳过，另各通过一次新旧 Worker 切换。相同五份 History 分别用 SDK 1.35.0 与 1.37.0 回放通过，覆盖原文字 Session、升级后 Session、带图 Turn 及后续文字 Turn。

本地诊断包版本为 `0.1.0a8+unified.20261201.1.visionsessiondiag.1`，SHA-256 为 `861de051c4edc549d1fc8c628371cc6bc70ad73514f5e5b9fe814bc4a8fd384b`。安装元数据、Python 与 CLI 版本一致。518 个 Python 文件与源码对应，打包暂存树仅替换版本常量。真实视觉模型、复合编排和完整媒体治理沿独立验收记录。

[SDK 用法](../../docs/vision-inputs.md#在-session-提交图片)
