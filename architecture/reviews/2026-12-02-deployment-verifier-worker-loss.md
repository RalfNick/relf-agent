# 部署准入下的验证节点 Worker 失联

本批沿原部署 Registry、根 Run、验证子图和节点 Action 取证。每个测试只开放
一个根 Run 额度，启动独立的初始和替换 Worker，并核对两者注册的 Release
一致。业务回执使用测试专用 SQLite EffectJournal，Temporal History 持有
验证采纳及容量结算。

测试分别记录实际节点的结束证据和外层部署 Activity 的结束证据。节点进入
业务执行后终止 Worker 时，原 Action 等待核验。即使取消把父业务 Run
推进到终态，缺少结束证据仍保留根额度。

若节点已写入回执、已结束，但部署 Activity 的结束证据尚未登记，替换
Worker 可查询原回执，父级可采纳结果。原部署 Activity 仍在闭合条件中，
Registry 保留根额度并拒绝另一个根 Run。

两份结束证据都已登记的断点在 Activity 返回 SDK 响应前触发。夹具通过
SDK Activity interceptor 等待与本次 Activity ID 和 attempt 匹配的原
部署结束记录，再终止初始 Worker。

## 首轮探针

首轮 4 项通过 3 项，Team 的回收用例在原 30 秒容量等待窗口超时。离线读取
已停止测试服务保存的 History 后，确认目标验证 Action 有两份结束证据，
同时验证子图还有一项并发 `ralf.temporal.control.v1` 已开始、未登记结束。
Registry 保留原额度，原释放请求记录 `definition_mismatch`。

复验夹具在 SDK 响应丢失前停止接收新的部署调用，等待已进入原执行包装器的
所有调用完成并登记结束，再终止进程。保持生产代码、容量条件和等待期限。
首轮日志、保存的服务数据库及该未结束调用的核对结果均保留。

## 最终复验

Team 与动态 DAG 均可在替换 Worker 后用原回执继续。动态 DAG 恢复第 0 轮
`replan` 后，在下一轮使用独立 Action、批准和业务证据。两组均核对原根
退休、同一提交回执及后续根 Run 的准入和结算。

源码与隔离 wheel 各通过相同的 72 项用例，零跳过。实时测试使用本机
Temporal CLI 1.9.1／Server 1.32.0 和 SDK 1.37.0，两次服务均正常关闭。
现有诊断包 `0.1.0a8+nodesessiondiag.12` 的 523 个安装文件逐项核对，
SHA-256 为 `40d9ce76b2cef5286c7ed5b4e52af400ad388c8add2cc2a8d1264d868d872757`，
依赖检查通过。此前冻结目录中的 8 份制品通过原 SHA-256 核对。

同一 wheel 在 SDK 1.35.0 和 1.37.0 上回放相同的 32 份部署 History。
其中两组持有额度的 Registry 无退休事件；两组正常回收的 Registry
各记录两个根的退休。原始摘要和用例清单一致。

原始运行记录位于 `dist/temporal-integration-20261126/framework-deployment-verifier-worker-loss-*`；
双 SDK 回放和首轮核对位于 `dist/framework-deployment-verifier-worker-loss-validation/`。
本次范围为无 Session 的公共部署准入，带 Session 的在途失联和生产
PostgreSQL EffectJournal 组合继续单独验收。
