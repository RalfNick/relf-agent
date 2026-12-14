# 2026-12-04 Ubuntu .91 验收定位与修订

Ubuntu 运行使用原 `.91` 四份制品，候选分支固定在 `1233a1e`，制品源码为 `01fdc5b`。
Data 通过 294 项、跳过 22 项。Installed 有一项失败，另外三组达到原 45 分钟作业上限。
工作流生成的取包证明与冻结清单一致。原包、私有草稿、作业日志和 Temporal 服务日志均保留。
[原运行](https://github.com/RalfNick/relf-agent/actions/runs/47263801836) ·
[.91 制品清单](https://github.com/RalfNick/relf-agent/blob/1233a1e/tools/unified_candidate_artifacts.json)

## Installed 的效果 ACK 与退休

`effect-ack` 失败栈停在阻塞解除后等待 `held_root_runs == 0` 的 30 秒内层轮询，
用例外层仍为 120 秒。原日志记录了失败位置，当时的关闭证据和 Registry 回执需要进一步采集。

原 wheel 的单项基线在本机通过。对 Registry 退休 Signal 注入两次超过原一秒 Activity
期限的延迟后，复现同一容量等待超时。采集到业务 ACK 已写入、延期 ACK 为零、关闭已封印，
且两次退休 Activity 失败。原 `drive` 契约要求对延期的退休继续显式驱动原 Run。

修订夹具独立覆盖业务 ACK 失败和退休传输失败。它只在观测到延期记录且原关闭证据允许恢复时
再次 `drive`，沿用相同的 30 秒轮询与 120 秒用例期限。断言继续覆盖原业务写入次数、
实际处理结束、封印和原容量归还。修订夹具使用原 `.91` wheel，在同一延迟下通过。

## History、Deployment 和 Composition

| 分组 | 归档证据 | 当前判断 |
| --- | --- | --- |
| History | 完整输出最后显示 504／561，89%，未输出测试失败。按冻结源码收集顺序，下一项为 Session 树原 Worker 重启的 `True-root-received` 边界。 | 证据指向累计运行时间。相邻用例在本机通过，原日志的进度换行不能确认取消瞬间的用例。 |
| Deployment | 前五批均通过，共 526 项。最后一批完整输出显示 144／208，69%，随后取消。 | 证据指向累计运行时间。最后公布进度旁的本地写入用例与前一批真实 Workspace 绑定用例在本机通过。 |
| Composition | 前两批通过 124 项，第三批显示第 72 项失败。按原收集顺序，失败对应 `postgres-True-dag` 的两轮 Session 原生模型历史用例。 | 作业到限前未输出该断言堆栈。同一用例在本机实际 PostgreSQL 与 Temporal 上通过，Ubuntu 的具体失败条件待复验。 |

本机剖析发现单份 History 回放会重复准备五种 Workflow。已知类型现在只准备 History
声明的 Workflow，沿用原 namespace、任务队列和 SDK 回放检查。线上 Worker 的注册与运行
行为保持原契约。三个长步骤记录逐项结果和最慢用例，五组选择、服务配置与 45 分钟作业
上限原样保留。

## 本机回归

本机使用 macOS ARM64、Python 3.12 与 Temporal Server 1.32.0。定向真实服务复验通过
8 项，覆盖三个归档边界、真实 Workspace、ACK 的三个执行义务和原封印退休恢复。
Temporal SDK 1.35.0 与 1.37.0 均回放通过同一组 20 份归档 History。
源码定向与打包回归共通过 182 项。原 120 秒和 45 分钟门槛继续用于后续 Ubuntu 同包验收。

## .92 复验制品

本地冻结 SDK `0.1.0a8+alignment.20261204.92` 与同批资料助手 `0.1.0+alignment.20261204.92`。
四份原始 wheel／sdist 来自同一不可变源码，均核对 SHA-256。由各自 sdist 及 SDK sdist 的
内嵌资料助手源码重建的 wheel 与原 wheel 字节一致。两套隔离安装均通过 `pip check`。

源码目录外安装本批 SDK，搭配 Temporal SDK 1.37.0，通过了受控 ACK 退休延迟、PostgreSQL 动态图和 Worker 重启
三项真实服务用例。两套隔离安装各回放通过相同的 20 份 History。
[.92 固定门禁清单](https://github.com/RalfNick/relf-agent/blob/9b87841f473e53b111744239a9b77b42a1c478d3/tools/unified_candidate_artifacts.json)
