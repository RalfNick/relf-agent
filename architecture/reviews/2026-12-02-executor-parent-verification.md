# 只读执行器的父级验证

纯 gate 通过后，Team 或动态 Workflow 可让已注册的只读异步执行器复核冻结
证据。SDK 和 Profile 用同一执行器注册名和配置。原父 Run 固定验证图、
执行器注册和预算，再沿既有验证子 Run 派发 `verdict` 节点。实际执行受原
授权、Action 审批、预算与停止契约约束。验证结果采纳仍使用公共 Verdict
Schema，并复核引用的原业务证据。审批等待时可重连并回复原 Action。

Local 校验原图计划及已提交的节点 Action 回执。Temporal History 保存原
派发和结果。验证子图沿用外置 Session 的会话身份以登记自己，实际只读
节点收到冻结证据和节点配置。节点不会追加业务会话，验证回执也不会进入
父级冻结的业务证据。

## 复现与修复

初始探针为 11 通过、2 失败。Local 将验证节点等待审批投影为未知结果，
现投影为等待审批并保留原 Action。Temporal 外置 SQLite Session 在登记
验证子图时缺少原 Session lineage。采集的 Activity 请求复现了登记校验
错误，补齐子图的原 lineage 与根快照后通过。原失败目录保留。

源码定向复验 13 项通过，包括 Local 的 SQLite 关闭重开、重复批准、
只读与预算限制，以及普通 Team／动态 Workflow、SQLite Session、
部署准入 History Session 中的 Worker 更换。在待批准节点取消时，
节点执行器未被调用。有批准的场景只调用一次。

## 验收制品

隔离诊断 wheel 为 `0.1.0a8+nodesessiondiag.12`，SHA-256 为
`40d9ce76b2cef5286c7ed5b4e52af400ad388c8add2cc2a8d1264d868d872757`。
523 个包文件在构建目录与隔离安装逐一核对，源码仅在诊断包版本字段有
差异。依赖检查通过。统一候选和首轮冻结目录共 8 份原制品通过原
SHA-256 核对。

源码和隔离 wheel 在独立本机 Temporal CLI 1.9.1／Server 1.32.0
服务上依次运行相同的 340 项用例，两轮均通过，零跳过。用例包含旧版父级
完成验证和真实进程崩溃恢复。JUnit 用例清单一致，两次临时服务均正常关闭。

隔离安装额外验证了 Local 单节点 DAG 的一次修订。首个复核 Action
返回 `replan`，原 Planner 在第 1 次修订收到反馈，第二个独立验证
子 Run 接受本轮证据，父 Run 成功结束。

同一诊断 wheel 在 temporalio 1.35.0 和 1.37.0 上各回放相同的 37 份
History，逐份核对原始字节摘要。18 份来自本轮定向复验，包含原父 Run、
验证图和节点、Session 及 Registry。其余 19 份来自上一轮父级节点回执
验收。回放额外核对验证输入、独立 Action、业务证据归属及取消后未执行。

测试记录位于 `dist/temporal-integration-20261126/framework-executor-parent-verification-*`。
安装与回放记录位于 `dist/framework-executor-parent-verification-final/`。

这一批覆盖单个只读执行器和已列出的 Session 组合，其他外置后端、
跨 Worker 在途执行和复杂重规划仍需专项证据。验收使用本机 Temporal
及固定业务输入，真实模型质量和外部采用另行验收。

SDK 与 Profile 配置见[只读执行器复核父级结果](../../docs/parent-completion.md#用只读执行器复核父级结果)。
