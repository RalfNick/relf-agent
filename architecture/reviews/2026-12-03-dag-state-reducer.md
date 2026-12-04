# 动态 DAG 的宿主注册 Python reducer

宿主用 `state_reducer_member()` 发布版本化归并成员，Planner 用
`state_reducer_dag_node()` 指明该成员的有序来源。接纳时校验原注册、
成员输出、父 DAG 的初始状态和覆盖权限，并核对当前值及更新列表的绑定。
已派发节点由原 CAS 修订契约保护。子 Run 使用现有受管理节点，父 DAG
采纳原返回补丁。旧定义只按既有通用成员规则解释。
[用法](../../docs/dynamic-dag.md#在动态-dag-中使用-python-reducer)

LangGraph 可根据运行时输入用 `Send` 创建分支，并用字段 reducer 合并结果。
本轮同任务对照由两边各自选择来源，再对已选更新执行相同的 Python 归并规则。
[LangGraph 动态派发](https://docs.langchain.com/oss/python/langgraph/graph-api#send)

## 验收

- Local 和真实 Temporal 使用父 DAG 中已采纳的状态。归并节点等待审批时
  重开 SQLite 或更换 Worker，原 CAS 拒绝已派发节点的来源重排，
  重复审批返回原回执。父节点检查点保存正确结果。
- 源码与隔离安装的相邻回归各 **271 项通过、29 项按配置跳过**。
  连接实际本机 Temporal 后，所选源码与安装用例各 **47 项通过、零跳过**。
  模型 Planner 验证通过离线 Provider 生成的结构化提案完成。
- LangGraph 1.2.24 与隔离安装的 RELF 使用同一初始状态和来源值。
  动态挑选两个来源时均得到 16，挑选一个来源时均得到 7。指南例子
  从隔离安装目录外执行，通过同一业务结果。
- 早期实现根据图形状判断 reducer 成员，回归复现了旧通用成员会被误识别。
  最终以显式版本标记启用专用校验。保留早期失败日志与 .128 诊断 wheel。
- 同一批 16 份 History 在 temporalio 1.35.0 和 1.37.0 上均通过回放，
  逐份核对事件数和 SHA-256。其中 3 份来自本批动态 DAG，13 份来自
  原静态 reducer 及共享状态覆盖用例。临时服务均已停止。
- 最终诊断 wheel `0.1.0a8+nodesessiondiag.129` 的 SHA-256 为
  `cb6e7f32f36cb0f0950b95a15473cad8148c4f6d8fa3ac94b34d5a2490e146d6`。
  579 个产品文件核对源码、安装包和隔离安装目录。两组原统一候选及
  .126、.127、.128 诊断 wheel 按原摘要校验。

证据保存在 `dist/framework-dag-state-reducer/` 及
`dist/framework-dag-state-reducer-final/`。真实模型规划质量、跨宿主
Worker 故障与 Ubuntu 原门禁继续独立验收。
