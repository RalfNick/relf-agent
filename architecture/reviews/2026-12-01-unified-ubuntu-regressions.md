# 统一候选 Ubuntu 回归定位

对照基线为 `862453f`。原 Ubuntu 运行的分支顶端为 `1c72f34`，只调整了 CI 的私有草稿取包方式。原运行使用 Python 3.12.16、Temporal SDK 1.37.0、Temporal Server 1.32.2。五组选择、`-W error`、45 分钟上限、服务版本和原草稿制品清单沿用原门禁。[原验收记录](2026-12-01-unified-candidate.md) · [原 GitHub Actions 运行](https://github.com/RalfNick/relf-agent/actions/runs/46571185178)

## 同一 History 对照

原 Ubuntu 运行保留 Job 与服务日志。版本对照的输入取自同一冻结候选此前本机真实服务生成的归档。在候选源码上，用原 Workflow ID、原 `default` namespace 和逐份核对 SHA256 的相同原始字节回放。两版 SDK 各通过 92 条归档路径，按 SHA256 去重为 49 份 History。覆盖了审批、托管节点、动态和嵌套编排、Session、回退及命令登记。原冻结 wheel 在隔离安装中的两版 SDK 上也各通过去重的 49 份。修复后两版 SDK 再次通过相同去重集合。Coding composition 原纯 History 指纹集合的摘要在修复前后相同。

两版 SDK 的源码均保留 2 秒 Workflow 激活检测及中断机制。原日志中的 `_InterruptDeadlockError` 在部分案例中又成为 pytest 的不可抛异常警告。归档回放及本地实际服务检查未发现 1.37.0 独有的确定性差异。Ubuntu 的负载、Python 补丁版本与服务时序仍需原环境验证。

## 失败分类与修复

| 范围 | 证据与修复 |
| --- | --- |
| deployment | 原候选在本机两版 SDK 都可复现卡死。测试把 SDK Worker 的上下文方法接到半初始化对象，缺少 SDK 读写的状态。后台失败后，从未发出取消宿主任务的信号。单 Worker 与多 Worker Host 用公共生命周期夹具覆盖真实停止、错误传播和所有权清理。另用真实 SDK 的 namespace 校验失败覆盖 Worker 退出及资源关闭。原部署首批增加逐项输出以便定位剩余卡点。 |
| installed | 原候选在本机两个 SDK 版本上均复现三个公开部署用例失败。当前接受与退休通过 Signal 加查询返回已登记回执，旧夹具还在拦截 Update。改为在成功读取原登记回执时注入丢失，在发退休 Signal 前注入传输不可用。保留原回执、重复读取、容量归还及不重跑业务等断言。 |
| history、composition | Ubuntu 日志多次停在复制父子证据、Session 通知诊断和绑定清单的栈帧。Workflow 运行中跳过完整终态诊断，终态通知仍走原校验。原生 JSON 树使用专用复制路径，保留验证、键顺序、对象隔离和内部引用关系，Python 元组及子类沿用原复制机制。原 History 的回放测试验证了已归档命令序列。归档中三份 14.5–16.6 KB 的载荷，单次复制的本机中位耗时下降约 40%，该测量只覆盖复制开销。 |
| Worker 替换时序 | history 有一项在原 drive 窗口结束时仍为 `running`。这项以及另外 12 项 history/composition 失败用例均通过本机定向检查。保留原期限与失败证据，在 Ubuntu 重验前仍按环境相关时序待复验记录。 |

## 复验边界

本机隔离验证使用 macOS ARM64、Python 3.12.7、Temporal Server 1.32.0 和实际 Redis 7.4.12、PostgreSQL 16.16、Qdrant 1.19.2。两个 SDK 各通过原失败的 16 项、部署首批 98 项和离线定向 197 项。 SDK 1.37.0 另在同一个本机 Temporal 服务上按原顺序完成 deployment 全六批，719 项全通过、零跳过，总耗时 781.7 秒。原冻结 wheel 与本机诊断 wheel 分别在源码树外通过安装组原三项失败用例，使用 SDK 1.37.0 和修复后的测试夹具。诊断 wheel 使用单独的版本后缀和目录。原四份制品、草稿和 GitHub 日志保留。

普通 CI 全库试跑在记录 1,928 项通过、71 项跳过及 3 项失败后停止。未修改的候选复现全部三项，其中一项 CLI 测试写死 Alpha 版本，两项独立 Coding 监督器测试的源声明校验失败。这些结果与本次远端契约问题分开保留。

本机 Docker Desktop 启动失败，Docker Unix 套接字未建立。Ubuntu 同门禁仍需复验。修复包含产品源码变化，远端验收前需要重新冻结唯一版本的修复包和源码，并继续用未发布草稿交接。原候选和原失败结果保留。
