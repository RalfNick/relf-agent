# 只读验证节点的 Worker 失联

本批复用 Team 和动态 DAG 的原验证子 Run、Action、审批和效果回执契约。
测试启动独立 Worker 进程，固定同一 Release，并以本机 Temporal History
和共享的测试用 SQLite EffectJournal 核对三种过程。

| 断点 | 验收行为 |
| --- | --- |
| 只读节点已开始执行，尚无结果时进程被终止 | 原 Action 等待核验，额度仍标记为未知，父 Run 保留未结束的执行义务。显式取消后父 Run 无结果，原执行义务仍可查询。 |
| 节点结束证据和回执已持久化，Activity 响应丢失 | 替换 Worker 查询原回执，父 Run 采纳原验证结论。提交、批准和核验命令重复发送时均沿用原回执，业务执行器只运行一次。 |
| 已保存的原验证结论要求修订动态 DAG，Activity 响应丢失 | 恢复原结论后，下一轮 Planner 收到本次反馈；新修订派发独立 Action，以当前轮的业务证据完成批准和采纳。 |

这三条路径均依赖原 History 的证据。进程退出、丢失响应或查询到效果各自
只说明一个事实。采纳验证结果还需要原 Action 的结束和结算。没有结果可供
核验时，验证节点不会因 Worker 切换重跑。

## 探针记录

首轮两个进程断点均通过。增加动态 DAG 后，首个探针已记录第 1 轮 Planner
收到原反馈，但测试在两次独立观察之间读到了前一轮审批状态，未取得任何可
批准项。夹具改为等待本轮 Action 出现在实际待处理项中，沿用原 35 秒
等待。失败记录保存在 `framework-executor-verifier-dag-replan-probe`。

本批复用既有 `0.1.0a8+nodesessiondiag.12` 隔离诊断 wheel。SHA-256 为
`40d9ce76b2cef5286c7ed5b4e52af400ad388c8add2cc2a8d1264d868d872757`。
安装包 523 个文件与构建源码逐一核对，产品源码与该安装包只在版本字段有差异。
测试代码单独复制到隔离安装目录。

源码和隔离 wheel 在本机 Temporal CLI 1.9.1／Server 1.32.0、
SDK 1.37.0 上依次运行相同的 68 项回归，均通过，零跳过。用例也覆盖原外置
SQLite Session、旧节点进程重启和部署准入审批。两个临时服务均正常关闭。
同一 wheel 在 SDK 1.35.0 和 1.37.0 上回放相同的 22 份新 History，
逐份核对原始 SHA-256。冻结目录中的 8 份原制品通过原摘要核对。

日志位于 `dist/temporal-integration-20261126/framework-executor-verifier-*`。
本次覆盖普通 Temporal 执行。其他外置 Session 后端、部署准入下执行中
Worker 失联，以及真实模型的重规划质量继续单独验收。
