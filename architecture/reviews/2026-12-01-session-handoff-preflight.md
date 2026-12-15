# Temporal Session 交接 Schema 与部署 History 回放

普通与部署 Session 在新建或空闲重绑时预检内置 `HandoffTeam` 的接收方 Schema 引用，覆盖嵌套团队。新绑定引用错误返回成员别名。已受理命令先走原回执路径。普通重绑只在原 Session 的新 Update validator 中对当前空闲绑定执行这项检查。部署 Session 在查找原 Registry 命令后、预留新命令前校验；原已保留的绑定信封继续交给原 Authority。

真实服务的首轮源码与隔离安装均为 5 通过、1 失败。部署 Session 能重开并返回原回执，但离线 Replayer 给 Workflow 的队列名为 `replay-None`，与 History 首事件的原队列不同。旧诊断包对同一份 History 复现失败，只还原原始 Task Queue 即通过。回放入口现从 History 首事件读取该队列，将它传给离线 Workflow 实例；线上 Worker 继续校验真实任务队列，回放也会检查 History 与已接受绑定是否一致。[Temporal SDK Replayer 源码](https://github.com/temporalio/sdk-python/blob/main/temporalio/worker/_replayer.py)

## 验收

- 初次回归复现普通创建、部署创建以及普通重绑三处缺口。修复后，同组源码和隔离 wheel 各 216 项通过，6 项真实服务用例在离线阶段跳过。
- 用本机 Temporal Server 1.32.0／SDK 1.37.0 运行原六项服务门禁，最终源码及隔离 wheel 各 6 项通过。包括拒绝错误绑定、原回执重试、无需发起业务 Run 的修复后重绑、Worker 替换，以及根／子 Run 和 Session History 回放。
- 新 wheel 在 SDK 1.35.0、1.37.0 上各回放同一份普通与同一份部署 Session 的旧 History，四次通过。只改部署 History 的首事件队列名时，两版 SDK 都拒绝。该负向探针另有 SDK 自身的未等待协程告警。SDK 1.35.0 的隔离安装另外通过 45 项 Session 客户端、Registry 和 Worker 沙箱回归。
- 用上一批 wheel 创建普通及部署 Session，各执行一次旧实现仍允许的错误配置重绑。升级测试 Worker 后，两种 Session 均取回原创建和重绑回执，旧 History 回放通过。以新命令尝试同一错误重绑均被拒绝。交叉安装探针初轮将元组与 JSON 列表直接比较，次轮误要求新旧部署 Release 的实现摘要相同。修正断言后两种 Session 均通过。部署 Release 仍指纹固定，旧 Release 的实际业务工作应使用相应兼容 Worker。
- 最终诊断包版本为 `0.1.0a8+unified.20261201.1.sessionhandoffr2diag`，SHA-256 为 `bbe9da5b259dacdbc1f40a1ec17464789963675752813f5251a2029bc44ffa37`。两批原统一候选共八份制品的哈希全部核对通过。正式 Ubuntu 服务矩阵仍单独验收。

[Session 使用说明](../../docs/temporal-sessions.md)
