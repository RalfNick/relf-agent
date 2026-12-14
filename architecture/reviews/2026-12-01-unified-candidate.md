# 统一候选与验收

SDK `0.1.0a8+unified.20261201.1` 和资料助手 `0.1.0+unified.20261201.1` 共用不可变源码 `61c420f1dc2dc3e1ddc5015fd1f92e8a9f886e56`。
源码提交的直接父提交为公开 `main` 的 `6895a8b`、开发分支的 `6b5fe32`、交互分支的 `d09ea73`。其上同时纳入原工作区的 Temporal 会话容量保护和历史观察优化。审批预览沿用 `80de9bd` 的终端控制字符转义，实际保存仍使用原报告字节。
[交付入口](../../docs/current-delivery.md) · [审批与回退](../../docs/claude-file-rollback.md)

## 冻结制品

库外安装与验证使用 `dist/unified-candidate-20261201/artifacts/` 中的以下四份文件。资料助手固定依赖同批 SDK。
维护[当时的制品清单](https://github.com/RalfNick/relf-agent/blob/862453f/tools/unified_candidate_artifacts.json)的提交同时更新官网源码锁定，网站检查按源码提交读取固定文档。源码、wheel、sdist 和隔离安装目录中的 SDK 486 项及应用 8 项产品文件逐字节一致。

| 制品 | SHA256 |
| --- | --- |
| `relf_agent-0.1.0a8+unified.20261201.1-py3-none-any.whl` | `05157894c7c30e444f8298597c6cdcb861d7be9ed4ce276a4a41b421641c643b` |
| `relf_local_documents_example-0.1.0+unified.20261201.1-py3-none-any.whl` | `fa04ab3268ece12301cb99548416b29b319ed25060a3462f3504befc7cc4427a` |
| `relf_agent-0.1.0a8+unified.20261201.1.tar.gz` | `75e86564bc220aab1c52a477e3b0e3e0192bb31b00e3e8c5b85a6d814b346d08` |
| `relf_local_documents_example-0.1.0+unified.20261201.1.tar.gz` | `d5f417205b1e65a825583805e29db7809a43b0ffee29665515375f27ae9cb2e7` |

原 Alpha、11 月 26 日集成包和第十批回退包及其历史验收按原 SHA 保留。候选首次制品保存在 `first-freeze/`，其资料助手核对步骤误用了 CLI 未提供的 `--version`，已更正为 `--help` 与发行元数据核对，最终制品使用上表 SHA。官网首次构建的本机遥测配置写入拒绝留存，关闭遥测后的本地构建通过。

## 本次验收

| 门禁 | 实际结果 |
| --- | --- |
| 定向源码与目录外安装 | 60 个模块、1222 个相同 ID。各 1219 项通过、3 项配置跳过。跳过两项固定 Claude Docker 镜像测试与一项显式真实模型测试 |
| 审批预览 | 每轮 28 个测试通过，覆盖终端控制字符、JSON 原文及恢复后保存的原报告字节 |
| macOS 数据分组 | Redis 7.4.12、PostgreSQL 16.16、Qdrant 1.19.2 上按原数据分组通过 274 项，零跳过 |
| macOS Temporal 交叉回归 | Temporal Server 1.32.0、SDK 1.35.0。源码和隔离安装各通过相同 21 项，覆盖原生 Session、容量处置、异步节点、编排重启与 Claude 回退 |
| 归档回放 | 同一 wheel 在 SDK 1.34.0 和 1.35.0 上各回放第 5–10 批的 36 份 History |
| 官网 | 14 份双语文档对锁定、40 项站点测试、32 页构建、59 个源码目标及双语离线示例均通过 |

本机广覆盖试跑在转入上述交叉路径后有序停止。交叉路径的首次源码轮 16 项通过、5 项失败，失败均由测试主进程与子 Worker 的导入路径不同引起。统一冻结源码导入路径后，按相同选例和原期限完成 21 项复验。安装轮使用原 wheel 通过。失败日志、各轮 XML、原历史回放与专用服务退出记录均保留在候选目录。

## Ubuntu remote-contracts

本机 Docker Desktop 启动超时且 Unix 套接字未建立。Ubuntu 验收待执行。本地真实数据和 Temporal 服务证据对应 macOS ARM64。

获准远端操作后，使用本候选提交和四份固定制品。按现有暂存模式创建 `relf-unified-private-stage-` 前缀的未发布草稿，在候选分支手动 dispatch `.github/workflows/ci.yml`，传入草稿 ID。暂存步骤检查候选源码归属、草稿状态、文件名和 SHA256。Ubuntu 安装组下载并安装经核对的原 SDK wheel；数据、History、部署和组合组使用同一候选源码。原 26 条 pytest 命令、五组汇总、每组 45 分钟及 Redis 7、PostgreSQL 16、Qdrant 1.19.2 保持原门禁。

远端第 1 次执行已结束。数据组通过，History、组合和安装组失败，部署组达到 45 分钟上限后取消。四份冻结原包通过草稿 SHA256 校验并保留。失败分类、修复及本地回归见 [Ubuntu 回归定位](2026-12-01-unified-ubuntu-regressions.md)。[原 GitHub Actions 运行](https://github.com/RalfNick/relf-agent/actions/runs/46571185178)
