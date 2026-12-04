# 工作流按业务条件合并状态

`ConditionalReducer` 将字段的条件、取值规则和版本一并纳入原定义。条件可比较
字段当前值和节点提交值，选择其中的路径或固定 JSON。静态图和动态 DAG 按原
拓扑及声明顺序投影。Team 按派发顺序投影并继续校验成员读写权限。
非法条件引用、声明版本、过大载荷及无效 UTF-8 在原验证边界返回明确错误。
[使用指南](../../docs/static-workflows.md#按业务条件合并字段)

LangGraph 的 reducer 支持对当前值和更新值执行自定义 Python 函数。这里的
条件声明使用现有纯条件和绑定语义，随同一份 JSON 进入 Local 和 Temporal，
由原 Run 与 History 中的节点结果重建。通用 Python callable reducer
仍待独立设计及验收。
[LangGraph reducer 文档](https://docs.langchain.com/oss/python/langgraph/graph-api#reducers)

## 对照和验收

- LangGraph 1.2.24 与安装的 RELF 候选使用同一组候选、初始分数和两条并行分支。
  两项分别覆盖评分不同和同分。两侧均观察到右分支先完成，均保留左分支结果。
  对照范围为这两项状态合并任务。
- 最终源码和隔离安装的相邻编排回归各 **497 项通过、25 项按配置跳过**。
  保留缺少 reducer 及非法 UTF-8 输入的两次失败记录。
- 源码与隔离安装分别连接独立的本机真实 Temporal，均通过 **59 项、零跳过**。
  新规则覆盖静态图、动态 DAG、Team 的原审批、Worker 切换和父子 History 回放，
  静态图与 DAG 另检查了节点当时的状态。两组服务均已停止。
- 25 份相同 History 在 SDK 1.35.0 与 1.37.0 上使用最终 wheel 回放，
  核对原事件数与 SHA-256。其中包括 11 份原按 ID 合并、3 份 ToolSource
  和 11 份该规则首轮 History。
- 旧五种内置 reducer 的选定定义与投影结果按原字节对照一致。安装后执行了
  指南示例与 JSON 往返。
- 最终诊断 wheel `0.1.0a8+nodesessiondiag.125` 的 SHA-256 为
  `4f48cfd813dbf0b118642ee871aa1a6f174a51c4216b22b0d7ad3ec40ee6835e`。
  归一化诊断版本号后，578 个产品文件与源码及隔离安装逐字节一致。
  两组统一候选及 .123、.124 诊断 wheel 保留并通过原校验清单。

本地证据保存在工作树同级的 `framework-conditional-reducer/` 和
`framework-conditional-reducer-final/`。真实模型规划质量、跨宿主 Worker
故障和 Ubuntu 原门禁各自验收。
