# Temporal 上线稳定性验收

本轮在本地 `2d2453e` 与开发分支 `6b5fe32` 的集成快照上验证。官网沿用公开 `main` 的 `096f554` 快照。上一候选、原 History 和历史失败报告按各自记录保留。[上轮候选](2026-11-26-temporal-integration.md)

## 会话容量保护

普通 Temporal Session 的观察 Activity 只接收原 Run、命令、队列和 Release 身份。包含完整业务请求的注册 Activity 保持原契约。Workflow 使用补丁标记回放旧入参。容量达到 40 MiB 时，Update Validator 拒绝新的 Turn，并向调用方返回 `CapacityExceeded`。原命令回执、查询及符合条件的 `skip_history` 保持可用。新业务从新 Session ID 和新命令 ID 提交。

40 MiB 是对普通 Session 在默认服务限制下的提前保护。单轮负载增长和自定义服务限制按目标部署验证。Deployment4 沿用原部署契约，已发布队列仍须使用匹配原源码摘要的 Worker。[Session 使用与恢复](../../docs/temporal-sessions.md) · [Temporal History 限制](https://docs.temporal.io/best-practices/worker) · [Update Validator](https://docs.temporal.io/encyclopedia/workflow-message-passing)

## 本地候选

| 制品 | 精确版本 |
| --- | --- |
| SDK | `relf-agent==0.1.0a8+integration.662a2f56ae46` |
| 资料助手 | `relf-local-documents-example==0.1.0+integration.662a2f56ae46` |

`dist/temporal-production-20261126/artifacts/` 保存两组 wheel、sdist 及 `SHA256SUMS`，应用固定依赖同批 SDK。`candidate-inputs.json` 固定 2,473 个构建输入及集成来源。验收记录为随附文档。实际安装须同时核对精确版本和制品哈希。

## 验收证据

- 集成源码定向回归 607 项、仓库外安装回归 298 项通过，均无跳过。冻结源码、sdist、wheel 和安装目录中的 SDK 468 个及应用 8 个产品文件逐字节一致。两条 CLI、`pip check`、starter 审批与恢复、重复审批和重复提交通过。样例业务只写入一次。
- 三份原 History 在 SDK 1.34.0 和 1.35.0 上各回放一次，合计 6 次通过。原始快照 SHA、Namespace、回放记录均留存。
- Temporal CLI 1.9.1／Server 1.32.0 与 SDK 1.35.0 的普通 Session 服务组 5 项通过。降低测试中的预算阈值以触发容量保护。基线失败、修复通过及采集的 History 均保留。受容量拒绝的提交未进入 Session History，原提交及处置的重复回执仍可恢复。
- 仓库外安装的两个 129 轮用例串行通过。每个 Session 均启动 129 个子 Run，原规则拒绝第 129 次模型派发，Provider 各调用 128 次。两份 Session History 均通过回放，服务没有终止 Workflow。原测试期限保留。
- 同一候选安装包在本机 Redis 8.8.0 和 Temporal 上另有 54 项通过，包括 16 项 Redis 原生会话续接与回放、1 项 Worker 重启后的容量处置，以及 37 项 Redis 适配器和事实索引回归。所有本轮专用 Redis、Temporal 及防休眠进程均正常退出。

| 129 轮场景 | Session History 事件字节 | 观察 Activity 调度事件字节 | 用例耗时 |
| --- | ---: | ---: | ---: |
| 无外置存储 | 26,754,284 | 431,252 | 124.635 秒 |
| SQLite 外置存储 | 30,322,453 | 1,064,558 | 201.231 秒 |

字节为各 protobuf HistoryEvent 的序列化大小之和。相较于上次 SQLite 用例的 38,342,857 字节，本次减少 20.9%。观察次数随调度变化。原 `main` 第 105 轮终止的报告和中间候选的并行失败继续保留。[原容量修复](2026-11-26-temporal-session-capacity.md) · [上轮候选](2026-11-26-temporal-integration.md)

## 上线门禁

CI 保留 `remote-contracts` 作为汇总门禁，拆为数据、History、部署、组合和仓库外安装五组。原 26 条 pytest 命令各分配到一组，每组仍限 45 分钟，Temporal 日志按组保存。静态核对覆盖原测试命令、服务配置、条件及 Bash 语法。

完整 Ubuntu `remote-contracts`、Redis 7／PostgreSQL 16／Qdrant 1.19.2 组合、目标环境的 Worker 切换与回退仍待验证。本机 Docker Desktop 缺少引擎连接入口，未获得该组合的本地证据。当前候选的结论限于本轮实际验收，公开 Alpha 和历史候选保持各自结论。
