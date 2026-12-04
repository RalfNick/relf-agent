# 编排与有界循环的组合条件

静态图、动态 DAG 和 `BoundedLoopPolicy.until` 共用 `BranchGroup`。
`all` 和 `any` 可以嵌套，组和叶可取反。每棵树最多 256 项，最大深度
16。按声明顺序短路，定义接纳时检查全部引用。引擎根据原任务和已采纳
上游结果执行分支。有界循环继续使用原有序回执和迭代限额。
[配置与示例](../../docs/static-workflows.md#组合分支条件)

`ModelDAGPlanner(compound_conditions=True)` 同时发布对应提示和本地递归
输出 Schema。旧等值条件继续使用已有 JSON 格式。LangGraph 也提供依据
图状态选择后续节点的条件边。
[LangGraph 条件边](https://docs.langchain.com/oss/python/langgraph/graph-api#conditional-edges)

## 验收

- 源码与隔离安装分别通过同组 310 项，零失败、零跳过。新增 10 项覆盖
  条件树校验、模型 Planner 的声明、顺序短路、原人工回复、SQLite 重开、
  真实 Temporal Worker 更换及有界循环复合停止条件。两次服务均已停止。
- 同一隔离 wheel 使用 Temporal SDK 1.35.0 和 1.37.0 回放同批 134 份
  History，事件数和 SHA-256 逐份一致，其中 14 份来自本轮复合条件。
- 隔离 wheel 为 `0.1.0a8+nodesessiondiag.32`，SHA-256 为
  `559ee210e2869846dc5bf22f621c75a97cc45f4b852034aa07c538e8e464b33c`。
  528 个产品文件在归一化诊断版本号后与源码和安装目录逐字节匹配。
  依赖、CLI、示例编译和 Profile 装配通过。所选旧默认 ModelDAGPlanner、
  BoundedLoopPolicy 身份，普通 Temporal 发布、Coding Worker 和纯 History
  callable 指纹与 `.31` 一致。原候选四份制品摘要复核通过。
- 新接口前的失败、首轮回归及独立复现均保留。首轮 307 通过、3 失败。
  两个有界循环用例的独立 Worker 清理了 `PYTHONPATH`，因此加载上一版
  安装包。定向复验采用只引用当前源码的独立 Python 环境。
- 首次隔离跑 309 通过、1 失败。仓库示例未随测试夹具复制，导致独立应用
  测试找不到 `examples/bounded_loop_workflow.py`。复制原示例后单项通过，
  产品 wheel 摘要相同。
- 第三个失败发生在 Temporal 普通动态 DAG 的对象输出。分支成功、原
  子 Run 结果正确，默认 CompleteVerifier 返回最后成员值。使用 `.31`
  和单条旧条件独立复现了同一差异。本轮跨后端复验使用已支持的显式列表
  输出，同时保留两个分支的结果槽。普通 Temporal DAG 的对象输出差异
  仍待处理。

模型 Planner 用例采用离线返回的计划，线上规划质量继续独立验收。
证据目录为 `dist/framework-compound-conditions-final/`、
`dist/framework-compound-conditions-red.log` 和
`dist/temporal-integration-20261126/framework-compound-conditions-*/`。
