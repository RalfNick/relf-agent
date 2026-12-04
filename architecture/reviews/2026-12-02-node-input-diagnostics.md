# Workflow 节点输入失败诊断

选中节点后，缺失的输入绑定或 Schema 校验失败会由原 Run 保存为
`validation_error`。错误对象的 `node_input` 提供节点 ID 与失败阶段
`binding` 或 `schema`。结构化错误只记录节点 ID、阶段和错误码。
`failure_trace()` 可在重连后定位原节点，嵌套 Run 仍沿原子调用关系
展开。Local CLI 的 `inspect` 和原失败事件使用同一记录。
[接入说明](../../docs/agent-api.md#inspect-a-failed-run-after-reconnecting)

Temporal 失败分支记录补丁标记。已有 History 回放沿用原错误格式，
新失败保留诊断字段。此前 SQLite 已保存的错误继续按原字段读取。
[Temporal Workflow 版本机制](https://docs.temporal.io/workflow-definition#versioning-workflows)

## 验收

- 先复现 SQLite 串并行、动态 DAG 和嵌套 Run 的 6 项诊断缺失。
  修复后补验无节点 Schema 的缺失绑定，以及重连后读取原失败事件。
- 源码和隔离 wheel 各通过同一组 187 项功能与恢复测试，零失败、
  零跳过。真实 Temporal Server 1.32.0／SDK 1.37.0 覆盖普通图的
  绑定与 Schema 两类失败、动态 DAG、部署准入和跨 Worker 的原错误、
  事件及审批回执读取。两轮均正常停止临时服务。
- 源码和隔离 wheel 各通过 288 项 Coding 指纹、部署准入与 Session
  状态契约测试。Temporal SDK 1.35.0 和 1.37.0 均以同一隔离 wheel
  回放同一批 68 份 History。16 份来自本轮，其余 52 份为原归档。
  新失败记录包含诊断补丁，原失败记录仍按旧格式回放。
- 独立进程以 `.26` 写入失败，再以 `.27` 打开原 SQLite 读取。
  原 `validation_error` 和旧 `RunFailure.to_dict()` 字段保持。
- 普通 Temporal 发布与 Coding 的纯 History 指纹保持。Coding Worker
  的 `TemporalParentWorkflow.run` 指纹随新诊断分支更新，固定发布
  的已有任务仍使用与原发布匹配的 Worker。
- 隔离 wheel 为 `0.1.0a8+nodesessiondiag.27`，SHA-256 为
  `08e246664c460077ab957de7ad1105c5f3a12ff721db16add9795d85210031e8`。
  526 个产品文件归一诊断版本号后与源码及安装文件逐项一致，
  与 `.26` 相比只有七个产品模块更新。CLI 和依赖检查通过。
  原统一候选四份 wheel／sdist 的 SHA-256 复核通过。

原始结果在 `dist/framework-node-input-diagnostics-final/` 与
`dist/temporal-integration-20261126/framework-node-input-diagnostics-*`。
Ubuntu `remote-contracts` 和生产 Worker 切换继续按独立门禁验收。
