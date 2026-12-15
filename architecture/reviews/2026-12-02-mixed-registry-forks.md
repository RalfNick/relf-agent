# Temporal 混合 Registry 的检查点分支

普通公共发布协议 2 的独立静态图和动态 DAG 可在 Registry 2、3、4 中启动分支。分支与同一部署的普通根、Coding 根及 Session Turn 共用原有容量。已有祖先关系、审批、回执和退休流程由各自的原 Workflow 与 Registry 推进。

首次接受分支时，原 Registry 从已退休的根记录核对 Scope、源 Run、原 SDK 执行实例及发布配置摘要，再预留分支名额。源 Workflow 的终态检查和节点证据仍来自源 History。分支 Worker 在获准后复核原证据，重复提交由 Registry 返回首次回执。

## 失败记录

- 首次执行 `dynamic-3` 测试时，分支回执查询拒绝 Registry 3。加入 Registry 3、4 后，静态图复测发现 Registry 已登记退休、源 Workflow 尚未采纳回复的窗口。改由 Registry 核对退休事实，并在实际服务上模拟退休回复丢失。
- 混合 Session 场景最初将 Provider 停在 10 秒 Activity 内，超时后关闭也失败。持久审批消除了夹具对 Activity 执行时间的依赖。重跑时还遇到固定 Session 身份重新查到上轮 Coordinator、测试读取错误的等待结果字段，已分别改用独立身份和 `ControlWaitResult.wait_reason`。测试分别保留主故障与清理故障。

本地失败日志、隔离安装包与 History 校验清单位于 `dist/framework-mixed-registry-fork/`。

## 验证结果

- 隔离安装使用 `0.1.0a8+nodesessiondiag.71`。wheel SHA-256 为 `67d7f828ea46008dc0d43ad9496d2da67418fa76dc39e7bae16d1683c0b3c764`。
- 同一 wheel 在 `temporalio==1.37.0` 下通过 233 项定向回归，含本机 Temporal Service 上的普通部署、丢失源退休回复、分支重连、取消和 Session 共享容量。
- 同一 wheel 在 `temporalio==1.35.0` 下通过 2 项实际服务检查，覆盖 Registry 3 动态分支重连与 Registry 4 普通分支和 Session Turn 的独立审批、容量限制与退休。Coding 接受、索引和关闭契约以 Registry 3、4 的状态测试覆盖。
- `temporalio==1.35.0` 和 `1.37.0` 均回放同一批 215 份 History。两次结果逐行一致，逐份核对原 SHA-256。该批次包含前轮 208 份、两份前轮 Registry History 和五份本轮服务 History。
- Coding 函数指纹与上轮候选逐项一致。原统一候选四份制品通过既有 SHA-256 清单核对。

## 待验收范围

本批次的 Coding 验证聚焦 Registry 的索引、容量、关闭和原回执，实测的混合工作负载使用普通分支和 Session Turn。Coding 与 Session Turn 自身作为检查点分支源仍待实现。继续保留原统一候选四份制品。

上一批原记录见[公共部署检查点分支](2026-12-02-public-deployment-forks.md)。
