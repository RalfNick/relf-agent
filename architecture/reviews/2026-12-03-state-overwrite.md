# 显式重置共享状态字段

`GraphState.overwrite_fields` 声明允许覆盖的状态字段。写节点可用
`state_overwrite(value)` 生成只含 `$overwrite` 的字段补丁。
覆盖值沿用字段类型和快照 Schema，后续普通补丁继续使用原 reducer。
使能覆盖后仍使用原静态图／动态 DAG 的拓扑及声明顺序，Team 仍按原派发
顺序及字段写权限采纳。覆盖只改变派生快照，原节点结果、审批回执与检查点
仍保留在执行记录中。
[使用指南](../../docs/static-workflows.md#显式重置共享状态字段)

LangGraph 可通过 `Overwrite` 清空累积字段。它在同一 super-step 对并行
覆盖和普通更新有专门的处理规则。RELF 的覆盖是按照既有顺序应用的字段更新，
覆盖后顺序靠后的普通补丁继续合并。
[LangGraph 的 Overwrite](https://docs.langchain.com/oss/python/langgraph/graph-api-state#bypass-reducers-with-overwrite)

## 验收

- LangGraph 1.2.24 和 RELF 隔离安装用相同的三阶段任务比较列表与计数器。
  普通空列表和零值更新最终保留三条记录、计数为 15。显式重置后均只留下
  本轮记录，计数为 2。
- 源码和隔离安装的相邻编排回归各 **509 项通过、28 项按配置跳过**。
  两个独立的本机真实 Temporal 实例验证源码与安装候选，各 **74 项通过、
  零跳过**。新用例覆盖静态图、动态 DAG 和 Team 的原审批、Worker 更换、
  状态重建及父子 History 回放。两个测试实例均已停止。
- 同一批 33 份 History 在 temporalio 1.35.0 和 1.37.0 上均通过回放，
  逐份核对事件数和 SHA-256。包括原按 ID 合并、原条件 reducer 和显式重置
  各 11 份。首次回放工具把 pytest 的当前目录软链接重复计入，去除重复路径
  后复验通过，保留原诊断日志。
- 保留最初缺少覆盖声明和初版覆盖后修改原补丁的失败记录。重新投影同一批
  更新的测试现已通过，原补丁保持原值。Team 无权写入的字段拒绝覆盖，
  未启用覆盖的字段保持原 JSON 含义。
- 最终诊断 wheel `0.1.0a8+nodesessiondiag.126` 的 SHA-256 为
  `54d87d68f2e3539ffac1f5ecaa5ff0ebe72feb2a39392d786e32ae1102a0d288`。
  578 个产品文件在归一化诊断版本号后与源码和隔离安装逐字节一致。
  旧内置 reducer 的代表性定义和输出按原字节核对通过，两组统一候选及
  前序诊断制品经原摘要复核。

日志、对照输入、原 History 和诊断 wheel 位于
`dist/framework-state-overwrite/`。该批覆盖 Workflows 和 Team 的声明式
字段重置。生产 Worker 暖切换、其他模型任务和 Ubuntu 门禁仍按各自验收执行。
