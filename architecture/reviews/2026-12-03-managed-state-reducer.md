# 在受管理节点中运行 Python reducer

应用可通过 `register_state_reducer` 为单个状态字段注册同步归并函数。静态图
通过 `state_reducer_node` 绑定明确的来源顺序。函数只在原受管理节点执行中
读取当前值与来源结果，输出仍走原状态覆盖、Schema 与执行回执。Runtime
接纳时校验字段初始值、覆盖许可和写节点声明。替换已固定的实现会被原派发
检查拒绝。同步调用沿原线程跟踪执行，收到取消后保持执行权威，等到原调用退出。
[使用指南](../../docs/static-workflows.md#注册-python-reducer-节点)

LangGraph 通过状态字段注解声明二元 reducer。RELF 此批将 Python 归并设置
为显式的受管理节点。检查点与 History 回放从原回执读状态。
[LangGraph Graph API](https://docs.langchain.com/oss/python/langgraph/graph-api#reducers)

## 验收

- LangGraph 1.2.24 和隔离安装的 RELF 使用同一个二元函数、初始值 1 和
  有序更新 3、2，均得到 12。目录外运行指南示例也得到 12。
- 源码和隔离安装相邻回归各 **346 项通过、25 项按服务配置跳过**。
  同组真实 Temporal 测试各 **57 项通过、零跳过**。新用例覆盖 Worker
  更换后批准原动作、顺序归并、原检查点与父子 History 回放。
- Local 回归覆盖缺少覆盖许可、原实现变化、重复审批和已完成 Run 重开。
  取消测试覆盖无 Local Engine 线程跟踪的执行路径，确认同步线程结束后才释放调用。保留缺少
  API／字段检查、内部节点帧接纳位置和合成预算不足的原失败记录。
  两个并发子 Run 使用已有 Temporal 的分支额度预留规则。
- 同一批 24 份 History 在 temporalio 1.35.0 和 1.37.0 上均通过回放，
  核对了原事件数与 SHA-256。输入包含 2 份本批 History、11 份原覆盖以及
  11 份原条件 reducer History。两个临时 Temporal 服务均已停止。
- 最终诊断 wheel `0.1.0a8+nodesessiondiag.127` 的 SHA-256 为
  `3f4b26519cb303a6bddae1af316a95e0d8c7ae7b55d1be8d88bdbfe0128da932`。
  归一化诊断版本号后，579 个产品文件与源码和隔离安装逐字节一致。
  两组统一候选和前序诊断包通过原摘要校验。

本地证据位于 `dist/framework-managed-state-reducer/`。该批覆盖静态图显式
归并节点和原审批恢复。任意图字段的自动 Python 投影、生产 Worker 故障及
Ubuntu 原门禁仍各自验收。
