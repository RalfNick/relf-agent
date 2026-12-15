# Local Session Turn 的检查点分支

从一个已结算的静态图或动态 DAG Turn 发起分支时，调用方提供尚未使用的 Session ID 和命令 ID。原 SQLite 事务核对 Turn 接受记录、Scope、资源、namespace、绑定、Run Release 和节点检查点，再登记目标 Session、写入已确认的早期会话回复、接受分支 Run 和首个 Turn。重复命令取回原回执。

分支使用源 Turn 之前的已确认回复，以及当前 Turn 选定检查点的已采纳节点。目标 Session 具有独立的 Turn 序号。原 Action、未采纳效果、成员历史、源 Turn 最终回复和此后的会话历史均留在原处。目标 Session 之后有新 Turn 时仍可作为分支源，已继承的回复通过首个分支 Turn 的固定摘要校验。

源码验证覆盖默认和命名空间会话、输入失败后的事务回滚、目标地址冲突、SQLite 重开后的回执及审批恢复、重复批准、分支续接和再次分支。动态 DAG 使用当前和退役计划版本，并保留原节点执行次数。

初始复现、夹具修正及实际回归日志保存在 `dist/framework-session-fork/`。相关入口见[会话文档](../../docs/session-api.md#从-local-session-turn-的检查点建立分支)。

## 验证

- 独立 wheel 为 `0.1.0a8+nodesessiondiag.74`，SHA-256 为 `cb538629cabb1e02df97020aede4cfd516153e447e5925d5fa3eb5c9ce65e3cb`。八个改动的产品模块与源码逐字节一致，原统一候选四份制品仍匹配原 SHA-256。
- 隔离安装的定向回归 216 项通过。一项实际服务用例在无服务的批次跳过，随后在本机 Temporal 服务中和公共 Registry 4 共用分支容量用例一起通过。公共部署两例使用原审批及取消契约。
- `temporalio` 1.35.0 与 1.37.0 均成功回放同一批 230 份 History。逐份 SHA-256 与两版结果核对一致。本批含 224 份旧记录和 6 份新服务记录。
- 新 SDK 选项启用 Local 同库 SQLite 的分支。Temporal Session Turn 与远程 Session 数据后端的分支仍待交付。Coding 函数指纹与 `.73` 相同。
