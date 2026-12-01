# 固定候选的真实服务与 Worker 演练

复用 2026-11-26 冻结的 `relf-agent==0.1.0a8+integration.662a2f56ae46` 和同批资料助手。两组 wheel、sdist 的 SHA256 均匹配原清单。五组 `remote-contracts`、原测试选择、45 分钟门槛和产品源码均沿用冻结快照。[原候选与验收](2026-11-26-temporal-production-readiness.md)

## 数据分组

在 macOS ARM64、Python 3.12 使用冻结源码执行 `remote-contracts` 的原数据分组。测试接入本机专用 Redis 7.4.12（DB 0、原生 Session DB 1）、PostgreSQL 16.16 和 Qdrant 1.19.2。274 项通过，零失败、零跳过，用时 35.06 秒。原 pytest 用例及 `-W error` 保持，额外保存 JUnit 和服务启停记录。PostgreSQL 和 Redis 使用官方源码本地构建，Qdrant 使用官方 ARM64 二进制，三份下载均核对官方 SHA256。[Redis 源码哈希](https://github.com/redis/redis-hashes/blob/master/README) · [PostgreSQL 源码哈希](https://ftp.postgresql.org/pub/source/v16.16/) · [Qdrant 发布制品](https://github.com/qdrant/qdrant/releases/expanded_assets/v1.19.2)

## Worker 切换与回退

用同一候选 wheel 在仓库外启动实际 Temporal Server 1.32.0、SDK 1.35.0 和 PostgreSQL 16.16。原多版本、关闭与重启契约及附加回退演练共 11 项通过，零跳过，用时 124.86 秒。

Agent、原生 Session 和 Graph Session 均完成 A → B → A 的默认 Profile 切换。每次切换前停掉原 Worker，恢复后审批中的 Run 仍留在其原队列。B 上已接受的 Run 在默认回到 A 后继续由 B 完成。重复批准和提交取得原回执，每个场景三笔业务效果各写入一次。角色及队列从 Workflow History 核对，新增场景的九份 History 均已回放并保存 SHA256。

另外使用上一候选的原 wheel `0.1.0a8+integration.ae531e327984` 与当前候选的原 wheel 启动独立进程，通过 1 项制品级验证，用时 10.90 秒。旧 Worker 恢复原审批并接收回退后的新 Run，当前 Worker 完成回退前已经接受的 Run。三笔 PostgreSQL 业务效果各写入一次，重复请求保留原回执，三份额外 History 回放通过。回退演练保留各自的原队列与 Worker 制品。

本轮服务、Worker 与防休眠进程均已退出。开发服务日志出现停机时的队列查询取消及一条 gRPC metrics trailer 告警，退出状态和测试结果均为成功。[原 Worker 路由契约](../../docs/temporal-profiles.md#多版本-host)

## Ubuntu 门禁

Docker Desktop 启动重试超过 CLI 的 55 秒窗口。后端日志显示 Electron 启动握手 `unexpected EOF` 并退出，引擎 socket 未创建。原失败及重试证据保留。完整五组 `remote-contracts` 仍待对同一集成快照执行。工作区保留至完整验收后提交。[GitHub 托管 Runner 规格](https://docs.github.com/en/actions/reference/runners/github-hosted-runners)

本地报告和演练脚本保存在 `dist/temporal-production-20261127/`。原制品和上一批验收记录保留。
