# Team 与 Workflow 的人工输入成员

`UserInputProvider` 作为普通 Agent 的可选 Provider，只使用一项已注册的
内置输入工具。Profile adapter 名为 `user-input`。固定问题由 Provider 配置，
动态问题由节点的 `{"prompt": "..."}` 输入提供。原 Action 记录问题并等待，
原 Schema 校验回复，成员用 `{"reply": value}` 返回已采纳值。
团队和图继续通过原成员结果和绑定传递该值。
[接入指南](../../docs/user-input.md#无需模型的人工输入成员)

AutoGen 也把人工参加团队作为显式入口，并在慢回复场景提供交接流程。
RELF 通过原问题归属、持久命令回执和原 Run 恢复实现这一交互。
[AutoGen Human-in-the-Loop](https://microsoft.github.io/autogen/stable/user-guide/agentchat-user-guide/tutorial/human-in-the-loop.html)

## 验收

- 初始新增能力复现保存在 `dist/framework-human-member-red.log`。
  首次静态图联调中，节点上下文在实际任务后加入 `role=user` 的参考记录。
  该次失败的原状态与消息顺序已保存。Provider 现在在识别任务和匹配工具回复时
  保持参考记录独立，原图编排和执行状态规则继续适用。
- 源码与隔离 wheel 各通过同一组 225 项，零失败、零跳过。新增 9 项覆盖
  固定与动态问题、结构化及 null 回复、错误拥有者、重复回复、Local 取消，
  以及 Team、静态图、动态 DAG 的 SQLite 重开和 Temporal Worker 更换。
  两次本机 Temporal 服务均已停止。
- 同一隔离 wheel 使用 Temporal SDK 1.35.0 和 1.37.0 回放同批 120 份
  History，其中 24 份来自本轮。事件数和 SHA-256 逐份一致。
- 隔离 wheel `0.1.0a8+nodesessiondiag.31`，SHA-256 为
  `973d266c8de8ec13a70f81eb45d44b79caaab92abfebeb2036959ecf92f457c5`。
  528 个产品文件在归一化诊断版本号后与源码及安装目录逐字节匹配。依赖、
  CLI 版本和文档中的无需模型 Team 运行示例通过。已登记的普通 Temporal
  发布、Coding Worker 与纯 History 指纹与 `.30` 一致，原冻结四份制品
  校验和均通过。

本轮证据在 `dist/framework-human-member-final/` 和
`dist/temporal-integration-20261126/framework-human-member-{source,installed}/`。
