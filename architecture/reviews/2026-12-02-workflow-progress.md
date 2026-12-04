# 静态图和动态 DAG 的 SDK 进度观察

LangGraph 的持久化支持按线程检查过程状态。RELF 的 `AgentRun.workflow_progress()` 让 SDK 在重连后用同一种结构读取静态图和当前采纳的动态 DAG。每份视图来自原 Run 的诊断观察。调用端沿用原 Scope、Release 和 RunRef 校验。[LangGraph 持久化](https://docs.langchain.com/oss/python/langgraph/persistence) · [RELF 接入](../../docs/static-workflows.md#重连后查看图节点进度)

## 契约

- 返回原父级状态版本、当前 DAG 修订、按计划排列的节点、状态、可见上游及托管标识。成功数门槛使用原记录中的获胜依赖。允许跳过的上游仍在声明列表中，节点输入可见的上游列表排除它。
- Local 静态图保留原图 Run 作为节点执行所有者。受托子节点显示原始子 Run，尚未开始的子调用可能只有调用 ID。
- Temporal 的父级观察存在传播延迟。复合子 Run 可能仍为运行态，同时已记录其子树的控制停点。视图使用这份已记录停点辅助展示，实际操作由原控制接口提供目标和摘要。
- 返回值仅包含进度元数据。调用端可按原 `RunRef` 重新读取。历史修订及原动作证据继续通过既有接口查看。

## 复现与验收范围

源码初始测试确认 SDK 缺少统一入口。Local 覆盖 SQLite 重开和 Scope 拒绝。Temporal 覆盖 Worker 更换、原始子调用身份和父级待审批观察的传播。嵌套 Team 静态图、静态成功数门槛、根动态 DAG 和嵌套动态 DAG 均通过同一 SDK 读取。保留待审批、完成和失败分支视图，并检查结果不包含夹具的原响应和回执内容。

隔离安装初轮缺少测试包初始化文件及共用夹具，采集错误保留在 `install-collection.log`。复验补拷测试文件，产品源码和 wheel SHA 保持。

## 结果

- 源码及隔离 wheel 各通过同组 288 项。按 JUnit 标识及结果逐项比对一致。两项需实际 PostgreSQL 的历史写入测试在本轮均跳过。本机 Temporal Server 1.32.0 的观察、审批恢复和 Worker 更换测试已执行，专用服务已关闭。
- Temporal SDK 1.35.0 和 1.37.0 从同一隔离 wheel 分别回放同批 158 份 History。逐文件 SHA-256 校验通过，两版结果一致。
- 诊断 wheel 为 `0.1.0a8+nodesessiondiag.53`，SHA-256 为 `1fe352114524b500dd001f25de64fafb966bfad241cdb48e4e13ee868caa6186`。534 个 Python 模块与工作区及诊断版本匹配。CLI、依赖、Ruff、格式及 Git 空白检查通过。原统一候选四份制品的 SHA-256 保持。
