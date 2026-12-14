# Temporal 公共部署 Session Turn 的绝对期限

非 Coding 公共部署协议 4 的 Agent、顺序 Workflow、图、Team 和动态 DAG 会话可传入
`deadline_at`。Registry4 将 UTC 截止秒计入原 `session_submit` 摘要。Coordinator
通过独立 `submit_deployment_deadline` Update 采纳原 Turn，原根的启动证据绑定请求、
Manifest、实际 Workflow 类型和父执行身份。[用法](../../docs/temporal-sessions.md#为-turn-设置绝对业务期限)

到期仍由原 Run History 决定。父编排向原后代传递截止时间，已有处理器、效果、
预算和退休由各自原协议结算。Coordinator 收到原退休及观察回执后释放会话。
容量推迟的 Turn 使用原命令、Run 身份和截止时间重试。换值会在原 Registry
发生幂等冲突。

## 失败与诊断

- `.93` 安装包在公共 Session Facade 拒绝截止时间，基线失败保留。
- `.94` 的会话检查点组合失败。原检查点投影按约定省略预算，使用启动请求校验
  投影会拒绝有效来源。最终包对照原执行实例的完整 Session proof，确认源投影和
  发布身份。独立分支沿用原种子契约，重新取得预算及回执。
- 两次本机复验跨过长时间的宿主停摆，History Activity 超时先于业务断言。
  原日志和记录保留，后续验证使用仅在测试进程存活时生效的空闲睡眠抑制，
  保持业务截止时间和原断言。

## 本机验收

- `.94` 上 Temporal SDK 1.35.0 与 1.37.0 分别通过 7 项实际服务用例。五种
  过期 Turn 零派发，嵌套处理器结束后原会话可接下一轮，容量推迟保留原截止时间。
- 最终诊断 wheel `0.1.0a8+nodesessiondiag.95` 的 SHA-256 为
  `2e7577b5f84f054a8ddc0831081217d3423b78ef8476d6e1cd0547c56e939dd0`。
  源码、wheel 与隔离安装的 556 个 Python 模块一致。CLI 帮助通过。
- 最终包在 SDK 1.35.0 和 1.37.0 上各通过 8 项实际服务回归。检查点用例
  验证已结算期限图 Turn 可启动新 Session，复用已采纳的首节点，新分支使用自己的
  执行期限策略。逐份核对五种过期根均无业务 Activity，以及嵌套三层原 Run
  共享截止时间和原父 Epoch。
- 两版 SDK 用最终包分别校验 SHA-256 并逐份回放同一批 325 份 History，结果一致。
  覆盖 197 份原基线、56 份中间候选及本轮最终包按两个 SDK 生成的 72 份。临时服务已关闭。
- 最终包隔离安装回归通过 488 项，73 项按服务条件跳过。271 项原 Coding
  Callable 指纹、`.94`、`.93` 和四份原统一候选制品通过校验。

Coding 的调用方绝对期限和该诊断包的 Ubuntu remote-contracts 继续独立验收。
