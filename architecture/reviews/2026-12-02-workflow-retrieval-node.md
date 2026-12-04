# 可直接装配的 Workflow 检索节点

静态图可使用 `register_retrieval_node()` 或 `knowledge-retrieval` Profile 工厂获取版本化 Knowledge 引用。使用受管理异步节点的原 Action、授权、审批、预算和回执。Profile 默认 SQLite 词法检索，可通过原组件注册表选择同步或异步 Knowledge 工厂。[接入](../../docs/managed-async-nodes.md#直接使用-knowledge-检索节点)

## 执行契约

- 执行时使用可信 Scope 和固定的 Knowledge 声明。引用经过预算校验、原组件验证和发布前的绑定复核。调用端可按原引用结构读取来源 ID、版本、文本和 URI。
- 默认 SDK 注册借用 Knowledge。Profile 通过原工厂持有其创建的资源，沿既有同步／异步装配关闭。无需模型即可运行所选图。
- 明确的验证拒绝记录为脱敏读取回执，再由原节点结果 Schema 拒绝。原 Action 的成本已结算，失效引用不进入流程结果。未确认的外部异常继续沿原效果恢复规则处理。
- 恢复后读取原 Run 可复用已采纳引用。知识更新后的新查询使用相应当前版本。

## 验收范围

首轮复现确认公共注册和 Profile 工厂缺失。实现试跑中验证拒绝初次被归入未确认效果。修正后，原读取回执可结算并由节点 Schema 明确拒绝。回归覆盖跨 Scope 与 namespace 隔离、来源版本在读取后变化、同步默认装配、异步工厂替换、审批静止时 SQLite 重开及 Temporal Worker 更换、重复批准和原回执采纳。

## 结果

- 源码回归 249 项通过，4 项实际 PostgreSQL EffectJournal 用例条件跳过。隔离安装共享服务首轮 248 项通过，既有默认示例按夹具规则跳过，因为同服务已使用其固定 Scope。在空的专用 Temporal 服务运行该示例通过，按 JUnit 验证两端的 253 个用例标识和合并结果一致。原报告和跳过证据保留。
- Temporal SDK 1.35.0 和 1.37.0 从同一隔离安装回放相同的 186 份 History，含 182 份原记录和 4 份新检索成功／来源拒绝的父级及工具子 Run 记录。逐文件 SHA-256 检查通过，两版日志一致。
- 本轮两个专用 Temporal Server 1.32.0 已关闭。诊断 wheel 为 `0.1.0a8+nodesessiondiag.58`，SHA-256 为 `3cfe24ea87e131514fce82565b2d72bdcfe36aab6aff53aea82e9372ba495228`。537 个 Python 模块与工作区及诊断版本匹配。CLI、依赖、Ruff、格式、Git 空白及原统一候选四份制品哈希验证通过。
