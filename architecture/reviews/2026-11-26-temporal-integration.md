# Temporal 会话恢复与本地集成候选

本轮在本地 `2d2453e` 上补齐会话历史处置，并将开发分支 `6b5fe32` 与 Temporal 修复纳入同一个隔离候选。官网目录使用公开 `main` 的 `096f554` 快照。六处官网冲突及开发分支上的其他官网修改留在原分支对应历史中。集成保留受管理异步节点、动态分发、有界迭代、HTTP 工具及资料助手交互修复。

## 会话恢复

普通 Temporal Session 对于已确认静默、因历史容量无法采纳的原 Turn，接受带命令 ID 的 `skip_history`。回执关联原 Turn ID、RunRef 和容量拒绝原因。重复提交同一命令返回原回执，错配 Turn 或 Scope 会被拒绝。Run 结果仍可单独查询，原会话已采纳的内容与外置数据仍按原证据留存。[使用方法](../../docs/temporal-sessions.md#串行-turn观察与关闭)

`remote-contracts` 将原生会话矩阵接入同一测试 Redis 服务的数据库 1。现有测试数据适配器仍使用数据库 0。原生会话步骤在缺少专用配置时会报错。

## 制品与安装

| 制品 | 精确版本 |
| --- | --- |
| SDK | `relf-agent==0.1.0a8+integration.ae531e327984` |
| 资料助手 | `relf-local-documents-example==0.1.0+integration.ae531e327984` |

候选目录为 `dist/temporal-integration-20261126/`。`artifacts/` 包含 SDK 和资料助手各自的 wheel、sdist 与 SHA256 清单，资料助手依赖上述精确 SDK。`candidate-inputs.json` 固定两条源码基线、集成 tree 与 2,472 项冻结输入，`integrated-source.patch` 保存基于 `2d2453e` 的集成差异。原公开发行和历史制品各按原记录解释。

## 核对结果

- 集成源码定向回归 607 项通过。仓库外安装回归 298 项通过，包括资料助手对三种不完整引号或转义的恢复。SDK 468 个和资料助手 8 个产品文件在冻结源码、sdist、wheel 和安装目录中逐字节一致。`pip check`、两个 CLI 及独立 starter 的生成、批准、重复审批、恢复与重复提交通过，样例业务只写入一次。
- 第一次隔离安装验证的三个资料助手用例因沙箱禁止回环监听而失败，另有一个探针通过 `python -c` 启动时错误断言了入口程序名。后续使用同一制品，验证实际 CLI 并在获准的本机回环上复验，原报告保留。
- SDK 1.35.0、Temporal CLI 1.9.1／Server 1.32.0 与本机 Redis 8.8.0 的 17 项测试全部通过，包含原 16 项 Redis 矩阵和大结果处置。真实服务测试先重启 Worker，再处置原 Turn，随后检查重复回执、原结果查询、下一轮历史与 History 回放。Redis 与 Temporal 均已退出。
- 长会话、Graph 和 Team 的三份原 History 在 SDK 1.34.0 与 1.35.0 上共回放 6 次，均通过。
- 两个 129 轮用例同其他批次并行时，无外置存储通过，SQLite 在第 13 轮触发 SDK 的 Workflow 执行保护并失败，原报告保留。
- 使用同一候选 wheel 在独立环境串行复验，SQLite 129 轮用时 213.652 秒并通过，安装后的大结果处置及 Worker 重启用例也通过。原测试期限与服务上限保留。验收记录保留并行失败和串行通过两轮结果。

整项 GitHub Actions `remote-contracts`、CI Redis 7 和完整发布平台矩阵待同一候选验证。源码改动保存在本地工作区，候选与报告保存于上述目录。
