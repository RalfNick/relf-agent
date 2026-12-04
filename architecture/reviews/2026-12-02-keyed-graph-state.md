# 按 ID 更新图和 Team 的共享状态

`GraphState` 新增可选 `merge_by_id`。它按字符串 ID 插入或整条替换有序
JSON 记录。只含 `id` 与 `"$remove": true` 的更新从快照移除对应记录。
静态图和动态 DAG 依拓扑及声明顺序投影。Team 依派发顺序投影，
成员的 `state_access` 继续约束可见和可写字段。原节点结果由 Local Run
记录或 Temporal History 保存。[使用指南](../../docs/static-workflows.md#按-id-合并记录)

LangGraph 的消息 reducer 同样支持按 ID 更新与显式删除。RELF 的规则作用于
声明了该 reducer 的有序 JSON 字段。[LangGraph Graph API](https://docs.langchain.com/oss/python/langgraph/graph-api#using-messages-in-your-graph)
[LangGraph 消息删除](https://docs.langchain.com/oss/python/langgraph/add-memory#delete-messages)

## 验收记录

- 保留新增 reducer 前的失败记录。本地集成夹具曾误用 `dataclasses.replace`
  重建编排定义，改用公开 `to_dict/from_dict` 后复验通过。
- 源码和隔离安装分别运行同一组 128 项，零失败和跳过。两次本机 Temporal
  测试服务均已停止。三种组合覆盖 SQLite
  重开、原审批回执去重、真实 Temporal Worker 更换和父子 History 回放。
  图与 DAG 场景确认后声明的分支先完成仍按声明顺序合并。
- 同一隔离 wheel 使用 Temporal SDK 1.35.0 和 1.37.0 分别回放同批 94 份
  History，逐份核对事件数与 SHA-256，其中 22 份来自本轮。
- 隔离 wheel `0.1.0a8+nodesessiondiag.29` 的 SHA-256 为
  `b77ddbb5c9462a23671e958fd846d7ca79739ebdc55ce51619812c70a8ac4675`。
  527 个产品文件在归一化诊断版本号后与源码及安装目录逐项匹配。CLI 版本、
  安装依赖和文档示例通过。已登记的普通 Temporal 发布、Coding Worker 和纯
  History callable 指纹与 `.28` 一致。原候选四份 wheel／sdist 摘要复核通过。

本轮证据位于 `dist/framework-keyed-state-final/`、
`dist/framework-keyed-state-red.log` 及
`dist/temporal-integration-20261126/framework-keyed-state-{source,installed}/`。
Ubuntu `remote-contracts` 及生产 Worker 切换继续按独立门禁验收。
