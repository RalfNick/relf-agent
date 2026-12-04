# 可组合的 Workflow 节点目录

同一 Profile 可组合既有默认、Knowledge 检索和自定义业务节点。SDK 也可对已构造的标准 Registry 调用 `NodeExecutorRegistry.combine()`。[接入](../../docs/managed-async-nodes.md#组合多个节点工厂)

## 契约

- 组合目录以原注册为准，保存原可执行入口、Schema、审批、回执核验和输出发布策略。每个来源继续使用自己的组件身份和资源。执行仍由原 Local 或 Temporal 权威调度。
- 已知的内建节点重名在预检阶段拒绝。构造后发现的重名触发原装配器回收。自定义的 Registry 派发或校验端口会被识别并拒绝组合，避免丢失原约束。
- 默认 Profile 工厂与用户的同步或异步工厂共用同一装配生命周期。组合目录只借用成员组件。

## 验收范围

原环境复现 SDK 和 Profile 缺少节点组合入口。复验覆盖工厂重名及逆序关闭、Schema 与发布注册保持、原目录后续添加与已组合目录的独立性。用同一个装配声明组合默认节点、SQLite 知识检索及需审批的自定义节点。审批等待时更新源文档，重开 SQLite 或更换 Temporal Worker 后仍发布原 v1 引用。重复审批返回原回执，下游业务操作执行一次。

## 结果

- Local 和 Temporal 专项共 6 项通过。首次 Local 验证误用了图的保留节点名 `input`，修正夹具后复测通过。原日志保留。
- 源码与隔离安装分别运行 270 项，用例和结果一致。各 267 项通过，3 项因缺少 PostgreSQL 而跳过。
- 私有诊断 wheel 为 `relf_agent-0.1.0a8+nodesessiondiag.59-py3-none-any.whl`，SHA-256 为 `8c3095341bb3f966f0f463d2651556aaa894e43fbf906dddeffa2a945e0dc7cc`。核对了 537 个 Python 模块，差异只有诊断版本号。隔离环境的 CLI 与依赖检查通过。此前统一候选的四份冻结制品仍与原 SHA-256 清单一致。
- 同一诊断包在 `temporalio` 1.35.0 与 1.37.0 上分别回放了 188 份逐一校验 SHA-256 的 History。包含 186 份既有 History 和本轮真实 Temporal 的父流程、工具子流程 History。两个版本全部通过，回放记录一致。本轮专用 Temporal Server 已关闭，数据库与日志已保留。
