# Workflow 输入 Schema

静态图、Team 和动态 Workflow 可声明 JSON Schema `input_schema`。
Python SDK 和配置加载器保留同一声明。静态图把 Schema 计入编译计划
摘要。动态 Workflow 把 Schema 固定在宿主定义，Planner 的提案与修订
继续使用原协议。校验在原权威接纳任务前发生，嵌套成员校验收到的实际
输入。受管理 NodeExecutor 仍按其注册的 Schema 校验节点输入。

Temporal Session 打开时固定业务定义，实际 Turn 到来时校验输入。无效
输入没有生成活跃 Turn。修正会话输入后使用新的命令 ID，避免复用普通
Session 命令 Registry 已保留的 ID。有效请求重提沿用原回执。独立 Run
的输入校验发生在原命令登记前，修正输入后可复用该次无效请求的 ID。
[用法](../../docs/static-workflows.md#声明-workflow-输入-schema)

这一增量补齐了编排定义的入口数据契约。LangGraph 的 Graph API 也允许
显式定义入口和输出 Schema。[LangGraph Graph API](https://docs.langchain.com/oss/python/langgraph/graph-api#multiple-schemas)

## 验收

- 源码和隔离 wheel 各通过同一组 125 项测试，零失败、零跳过。覆盖
  Python 和配置往返、Local 重开、嵌套子任务预算、普通与部署准入
  Temporal 的独立 Run、无效 Turn 拒绝、重连及原回执。实际 Temporal
  Server 为 1.32.0，SDK 为 1.37.0。两次运行均正常停止临时服务。
- 同一诊断 wheel 分别使用 Temporal SDK 1.35.0 和 1.37.0 回放相同
  40 份 History。8 份来自本轮的普通和部署准入 Run／Turn，32 份为
  此前的消费和 Worker 接管记录。两个版本逐份匹配 SHA-256 和事件数。
- 源码和隔离 wheel 各通过 288 项指纹、部署准入与 Session 状态契约
  检查。普通 Temporal 发布身份保持。Coding 复合执行的四处登记指纹
  随准入校验更新，其中三处属于纯 History。旧指纹在原诊断包 `.24`
  上通过，在 `.25` 上按原规则拒绝。固定发布中已有的 Coding 或部署
  Run 继续由原发布匹配的 Worker 恢复。
- 隔离 wheel 为 `0.1.0a8+nodesessiondiag.25`，SHA-256 为
  `6b96380acb73b444c34e3dab7331aded966be2f8175352f743bed2f6609761a7`。
  526 个产品文件按诊断版本号归一后与源码及安装文件逐项匹配，CLI
  版本与依赖检查通过。原统一候选四份 wheel／sdist SHA-256 复核通过。

早期记录保留了缺少输入 Schema 的 10 项复现，以及夹具导入错误、混用
独立发布与会话发布的失败。普通 Session 的命令记录行为已用新命令 ID
复验。回放脚本首轮将 pytest 的目录符号链接也计入文件数，保留初次记录，
按独立 History 文件逐份复验通过。

原始日志位于 `dist/framework-workflow-input-schema-final/` 以及
`dist/temporal-integration-20261126/framework-workflow-input-schema-*`。
Ubuntu `remote-contracts` 和生产 Worker 切换继续按各自门禁验收。
