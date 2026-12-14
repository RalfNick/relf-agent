# 2026-12-04 框架审查修订验收

## 本地候选

SDK 为 `0.1.0a8+alignment.20261204.91`，资料助手为 `0.1.0+alignment.20261204.91`。
四份制品来自源码提交 `01fdc5bbcae20754822e21ea28b9fe7cde989ab0`，
名称与 SHA-256 见[固定门禁清单](https://github.com/RalfNick/relf-agent/blob/1233a1e/tools/unified_candidate_artifacts.json)。
SDK 的 621 个文件及资料助手的 8 个文件均与源码和 SDK sdist 中的对应内容一致。
两个 sdist 重建的 wheel 与原 wheel 字节一致，从 SDK sdist 内嵌源码构建的资料助手 wheel
也得到了相同结果。两套 Python 3.12 隔离安装均通过 `pip check`，两个 CLI 可以启动。

## 修复与恢复行为

- Local 在并行审批拒绝时一并退休待答的兄弟 MCP 写动作，保留原未知效果与预留额度。
  SQLite 重新打开后仍能阻止相同参数的并行重复写，`false` 和 `0` 具有不同的效果身份。
- Temporal 在原 History 上核对每轮准入。首轮超时且未获准派发时释放额度。已领取的续传
  使用原 Activity 的结束证据，业务效果未知时仍由原 Action 核验。实际执行超时继续保留远程
  执行不确定性。16 份基线 History 沿用原有回放分支。
- RunTree 只为已交付事件推进游标。Local、Temporal 和 A2A 的末次事件扫描等待执行结清，
  断线后可按上一次已交付位置恢复。

## 本机验证

SDK 打包、发布门禁和私有取包测试通过 117 项。下表为 macOS ARM64、Python 3.12 的冻结包验证结果。
本机服务使用 Temporal Server 1.32.0 和 PostgreSQL 16.16，时间限制沿用原测试及运行器设置。

| Temporal SDK | MCP／工具服务回归 | 运行树／取消及回连回归 | 同一组 History 回放 |
| --- | ---: | ---: | ---: |
| 1.35.0 | 339 | 25 | 20 |
| 1.37.0 | 339 | 25 | 20 |

两版的 MCP 合并轮均触发本机运行器的 240 秒总时限，进程及服务已关闭。
同一制品和测试集合拆为 197 项基础 MCP 与 142 项受管理服务两批，
每批保留 240 秒运行器时限及原有用例期限。该结果与原合并轮超时一并保留。

独立安装后的资料助手通过 83 项本机回归，包括跨进程审批与恢复。回放使用原 16 份 History
和本轮采集的 4 份 History，两版 SDK 校验相同的文件摘要。

## 历史与交付状态

保留 `.89` 和 `.90` 原包。`.90` 中间候选在未领取 Activity 的新增回归中进入
`waiting_reconciliation`，该定向用例在 `.91` 确认 `mcp_form_not_started`、零未知额度及结清。
基线失败及完整日志保存在本机制品目录。该目录另有可机读的验收结果 `verification.json`。

该候选随后已在 Ubuntu 按原条件运行。结果见[.91 远端验收与修订](2026-12-04-ubuntu-91-follow-up.md)。
本地私有草稿夹具已验证制品名、版本、来源提交和四个摘要。
