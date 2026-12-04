# 通过 HTTP 读取原 Task 失败链

宿主可通过 `enable_failure_trace=True` 启用可选的
`tasks/failureTrace` 方法。客户端使用 `get_failure_trace(task_id)`
读取原 Task 的失败链。返回原子任务路径、节点 ID、失败阶段和被拒绝的
Action ID 等定位信息。读取沿用现有 Scope 校验及父子归属证明。
数据不需要新的命令回执，也不会触发宿主唤醒。
[使用说明](../../docs/http-run-controls.md#read-the-original-failure-trace)

本地和 Temporal SDK 与 HTTP 共用原失败遍历。Local 逐个核对原父 Run，
Temporal 校验子执行意图、启动证据、发布与子任务身份。响应只投影定位字段。
白名单与客户端校验拒绝未知字段、错配的 Task ID、重复 ID、非法阶段和
脱离原失败路径的记录。现有审计保存脱敏操作及 Task 引用。

## 验收

- 源码与隔离 wheel 各通过同一组 126 项，零失败、零跳过。
  覆盖独立回环 HTTP 服务和客户端重连、SQLite 重开、被拒绝的原审批、
  Scope 拒绝、错误父子归属、客户端畸形响应、真实 Temporal Worker 更换，
  以及既有回环 PostgreSQL／Temporal 控制和事件游标。临时服务均已停止。
- Temporal SDK 1.35.0 和 1.37.0 均用同一 wheel 回放同一批 72 份 History。
  其中 4 份来自本轮，其余为已归档记录。两组逐份匹配 SHA-256 和事件数。
- 普通 Temporal 发布、Coding Worker 与纯 History 的已登记 callable
  指纹与 `.27` 一致。固定部署仍按原发布匹配 Worker。
- 隔离 wheel 为 `0.1.0a8+nodesessiondiag.28`，SHA-256 为
  `13588763ad8417bc4f41d07b7d93e45a177997b18cd2709d84a0fdaf07ea45cf`。
  527 个产品文件在诊断版本号归一后与源码及安装文件逐项匹配。
  CLI 与依赖检查通过，原候选四份 wheel／sdist 的 SHA-256 复核通过。

保留初始缺失能力的 8 项复现，以及补齐客户端方法清单与审计操作名之前的
测试失败。验收证据位于 `dist/framework-a2a-failure-trace-final/`
与 `dist/temporal-integration-20261126/framework-a2a-failure-trace-*`。
Ubuntu `remote-contracts` 和生产 Worker 切换继续按独立门禁验收。
