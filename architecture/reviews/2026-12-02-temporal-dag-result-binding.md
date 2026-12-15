# Temporal 动态 DAG 的默认完成结果

修复前，普通 Temporal DAG 已经计算出声明的对象、引用或字面量结果，
但默认完成 Activity 有时只收到各成员结果。于是普通对象输出可以被替换成
最后一个成员的值。旧 wheel 上的实际对象输出失败及原始 History 已保留。

新 Temporal 执行把原 DAG 计算结果交给默认 `CompleteVerifier`，与 Local
采用同一结果契约。覆盖对象、早期节点引用、显式 `null`、列表和省略输出时
的节点汇总。开始验证时冻结候选，原 CAS 和命令回执拒绝迟到的
输出改写。现有执行阶段继续支持原修订。
[结果与修订](../../docs/dynamic-dag.md#默认完成结果与修订)

新 History 标记选择完成路径，保留原列表标记和旧结果回放代码。
Coding 历史校验只针对确切的前一套已归档纯指纹和当前一套指纹接受这次迁移，
记录的 Worker 仍按原完整指纹匹配。普通 Temporal 发布身份与原快照一致。
[Temporal Workflow 版本标记](https://docs.temporal.io/develop/python/workflows/versioning#versioning-with-patching)

## 验收

- 源码和隔离安装分别通过同一组 222 项，零失败、零跳过。覆盖普通、
  组合条件和 Coding 图，包含 SQLite、真实 Temporal Worker 更换、验证
  Activity 并发修订以及真实本机 PostgreSQL。两个最终验证环境均已退出。
- Temporal SDK 1.35.0 和 1.37.0 各回放同一批 170 份 History，
  逐份核对事件数与 SHA-256。旧对象 History 保留原成员结果，新对象
  History 含新标记及验证 Activity 的完整绑定值。

- 保留修复前真实对象输出失败，以及首轮源码回归的 221 通过和 1 失败。
  首轮唯一失败是夹具把省略输出的 Local 结果错误地预期为标量。核对原
  Workflow 规则后，改为按节点 ID 汇总，并用这个预期在两种权威重验。
- 使用 `.32` 在实际 Temporal／PostgreSQL 上独立生成三份原 Coding 历史，
  包含父 Workflow 和两个子 Workflow。另保存修复前对象输出失败的历史。
  两版 Temporal SDK 均使用最终隔离包通过这四份历史回放。
- 隔离 wheel 为 `0.1.0a8+nodesessiondiag.33`，SHA-256 为
  `cb99cde1b97f4893d2fa70a6feab9fe06c8396d4733274a11818567d92096b7b`。
  528 个产品文件在归一化诊断版本号后与源码及安装目录逐项匹配。
  CLI、依赖和原四份冻结制品摘要复核通过。

本轮证据在 `dist/framework-dag-output-final/` 与
`dist/temporal-integration-20261126/framework-dag-output-*/`。
旧 Coding 回放的指纹证据来自本轮固定 Python 3.12 构建。
