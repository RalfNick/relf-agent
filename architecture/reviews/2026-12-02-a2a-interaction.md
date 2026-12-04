# A2A 人工交互与 Temporal 顺序 Plan 恢复

A2A 宿主启用 user input 和 Run controls 后，调用方可以从根 Task 读取原 Run 树
的待回复问题、审批和工具效果核验目标。每项使用原所有者和身份。输入附带
所有者状态修订，调用方可用它提交条件命令。HTTP 等待结束后，业务命令仍由
Local 或 Temporal 原权威接纳并返回原回执。
[远端交互 API](../../docs/http-run-controls.md#discover-human-controls-across-a-run-tree)

设计参考了上层运行统一呈现嵌套操作的交互方式。本实现通过原 Run/Action
工作流发现和定位目标，查询端逐个读取所有者。并发状态改变由原命令回执确认。
[OpenAI Agents SDK 人工介入](https://openai.github.io/openai-agents-python/human_in_the_loop/)

## 顺序 Plan 回归

扩大回归时，在源码和诊断 wheel `0.1.0a8+nodesessiondiag.35` 分别发现
两项既有 Temporal Plan 跨进程恢复失败，两边均为 175 通过和 2 失败。
前一轮隔离 wheel `0.1.0a8+nodesessiondiag.34` 复现相同结果。
失败发生于业务完成之后，实际输出为 `{"worker": "Selected wire"}`，
公开顺序 Plan 约定的结果为 `"Selected wire"`。前一轮的 DAG 输出修复
同样采纳了仅为调度而构造的内部 DAG 的汇总结果。

通过新增 `ralf-flat-plan-completion-result-v1` 标记恢复新 Temporal 顺序
Plan 的原结果契约。已经使用映射结果完成的 History 在缺少新标记时
继续回放原完成命令。显式 DAG 的输出绑定、候选冻结和旧 History 路径
仍沿其版本标记。普通 Temporal Release 与纯 History 指纹一致，
实时 Coding Worker 完整指纹只变化于 `TemporalParentWorkflow.run`，
旧的固定发布继续使用匹配的 Worker。
[顺序 Plan 契约](../../docs/orchestration.md#plan--execute--verify--replan)

## 本机验收

- Python 3.12 下，源码和隔离 wheel 各通过同组 184 项，零失败、零跳过。
  覆盖本机真实 HTTP、SQLite、Temporal Server 1.32.0／SDK 1.37.0 和
  PostgreSQL 16.16，包含 Plan、DAG 以及串行 Coding 图的恢复。
- 最终诊断 wheel 为 `0.1.0a8+nodesessiondiag.36`，SHA-256
  `196adbc1bddc6e31ca37e1fe90fbb9cfe097585fe7cf5f62814c30030b5168f1`。
  归一化诊断版本号后，530 个产品文件在源码、wheel 和隔离安装目录逐项匹配。
  CLI、依赖和原四份冻结制品校验通过。
- 同一最终 wheel 在 SDK 1.35.0 上通过三项真实 Temporal 验证，
  包含交互 API 的 Worker 替换、原输入在提问后的恢复以及答复回执丢失后的恢复。
  逐份核对新旧 Plan 的 History 标记、验证 Activity 输入和结果。
- SDK 1.35.0 和 1.37.0 分别回放同一清单的 44 份 History，
  包括 8 份映射结果版本的 Plan 恢复相关记录及 36 份既有普通和 Coding
  记录。按输入文件核对事件数与 SHA-256。
- 回归覆盖原目标归属、重复回复与审批、观察超时和取消、错误 Scope、
  篡改目标、根取消后移除问题与审批，以及保留未知工具效果核验目标。
  新交互本机探针 9 项通过。早期工具和服务装配、图节点与子 Run 归属的夹具调整及宽回归失败
  记录保存在原轮次。

源码与隔离安装的本机服务证据在
`dist/temporal-integration-20261126/framework-a2a-interaction-*/`。
旧 Plan 恢复证据在 `dist/temporal-integration-20261126/framework-flat-plan-legacy-capture/`，
最终包和双 SDK 回放在 `dist/framework-a2a-interaction-verified/`。
Ubuntu 和跨宿主服务仍需各自验收。
