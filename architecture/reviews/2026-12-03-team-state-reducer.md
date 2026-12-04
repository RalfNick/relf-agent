# Team 的受管理 Python reducer

团队宿主通过 `state_reducer_members` 选择已注册的归并成员，声明固定函数版本、
目标字段及读、写、覆盖权限。默认 `ReducerTeam` 根据配置收集来源，自定义策略
通过 `team_reducer_call()` 提交原调用 ID 和顺序。运行时从已成功结算的子 Run
读取业务结果，按指定顺序和当批状态构造输入。结果经受管理节点采纳并投影
到共享状态。未启用此声明的已有 Team 保留原定义和输入输出。
[使用指南](../../docs/orchestration.md#用-python-reducer-归并成员结果)

## 验收

- 用缺少公共扩展入口的早期失败作为回归起点。追加检查拒绝伪造值、未知或
  重复来源、缺失字段权限，以及归并输出中未授权的字段。
- Local 从 RuntimeProfile 装配执行器和默认策略，在归并 Action 等待审批时
  重开原 SQLite。Temporal 更换 Worker 后继续原 Team 和它的原有子 Run。
  重复批准返回原回执，归并函数按指定顺序调用两次，History 回放沿已采纳结果。
- 源码与隔离安装的离线回归各 **252 项通过、20 项依服务配置跳过**。
  连接实际本机 Temporal 后，同一组选定用例在源码和隔离安装下均为
  **272 项通过、零跳过**。两轮临时服务已关闭。安装后从源码目录外运行
  指南示例并检查 CLI 入口。
- 相同初值 2，按 high=3、low=2 依次执行 `2 * current + incoming`。
  AutoGen 0.7.5 的 GraphFlow 汇合与 RELF 的 Team 都得到 16。这项对照
  覆盖离线编排和业务结果。恢复证据来自 RELF 的独立回归。
  [AutoGen GraphFlow](https://microsoft.github.io/autogen/stable/user-guide/agentchat-user-guide/graph-flow.html)
- 同一批 19 份 History 在 temporalio 1.35.0 和 1.37.0 上全部回放，
  两组的逐份事件数及 SHA-256 相同。其中 3 份来自本批 Team，
  16 份来自已保留的静态归并、动态归并及字段覆盖。
- 诊断 wheel `0.1.0a8+nodesessiondiag.130` 的 SHA-256 为
  `4de402eaf1bc744b8e8b91bcda01be60faf2274e4cb0fd89456f4dc9fe034d84`。
  核对了源码、wheel 和隔离安装中的 579 个产品文件。原统一候选两组
  制品及前一批 .129 wheel 通过原摘要校验。

日志、原 History 和诊断包位于 `dist/framework-team-state-reducer/`。
真实模型任务质量、跨宿主恢复及 Ubuntu 原门禁继续独立验收。
