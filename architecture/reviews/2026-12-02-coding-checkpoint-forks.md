# Temporal Coding 图的检查点分支

新公共协议 3 发布在启用 Coding composition 时固定分支协议和对应源码。已结算、已退休的静态图或动态 DAG 可以通过 `AgentRun.fork_from_checkpoint()` 申请独立的根名额。原 Scope、Namespace、发布、源 SDK 执行实例、提交回执和退休事实仍由原 Registry 与 Workflow History 校验。

分支采纳已结算的节点值。后续 Coding 子调用使用各自的 Action、审批、效果回执及运行身份。Coding 权限校验依据已登记请求中的分支标记选择预期 SDK Workflow 类型，并与真实 SDK 描述核对。旧发布的普通父 Workflow 类型和 Coding 函数指纹沿用已有契约。

## 保留的失败

- 上轮 `.71` 隔离包复现 Coding composition 发布缺少分支声明。首次源码试跑在运行中遇到源码变更，固定发布检查拒绝后续 Activity，该结果单独保留。
- `.72` 隔离包的动态 DAG 复用了已完成节点。静态图后续调用在原 Coding SDK 身份核对处被拒绝。真实 History 记录分支已获准并复核源节点，但注册后续子调用时返回 `definition_mismatch`。定向回归复现了 Coding 许可硬编码普通父 Workflow 类型，修复后继续拒绝伪装成普通父 Workflow 的分支。
- `.72` 的测试资源删除夹具也硬编码了父 Workflow 类型，导致原证据已闭合的分支仍保留测试 Schema。夹具现在同时核对已登记分支请求、SDK 描述和启动 History。新实际用例检查关闭结果与 Schema 清理结果。
- `.73` 首轮静态图已到达分支的新审批。复用测试 Worker 上下文结束时关闭了原 Assembly，第二个 Worker 因原 Runner journal 已关闭而启动失败。冷交接用例保留宿主 Assembly，分别启动并停止两个 Worker 进程。
- 冷交接后，原回执、审批和新增 Coding Action 均通过。额外的超额提交经过 Signal 拒绝，其查询回执不足以让清理夹具从 History 证明该提交从未接受，触发有意保留。静态图用例单独验证分支实际占用唯一名额及可清理性。超额提交拒绝继续由公共部署容量回归覆盖，清理仍要求原 History 证据。
- 后续两次复验在源 Run 的 Tool 阶段记录了 SDK 90 秒 `StartToClose` 超时，源 Run 未能退休，分支也未提交。其中一次 Assembly 关闭返回 `CloseIncomplete`。原 History、Schema 和未采纳写入均保留。新建临时服务后用同一候选和原期限复验通过。

前轮验收见[混合 Registry 分支](2026-12-02-mixed-registry-forks.md)。诊断制品、原失败和校验记录保存在 `dist/framework-coding-fork/`。

## 验证

- 隔离 wheel 为 `0.1.0a8+nodesessiondiag.73`，SHA-256 为 `197a8d05ef2beb951e48c23647b7bc57d9e8fbfa8cae6d3f453e38912e56ab77`。Coding 函数指纹与 `.71` 逐项一致。原统一候选四份制品通过原清单核对。
- 隔离安装通过 267 项发布、配额及运行契约回归和 92 项清理夹具回归。第一次清理夹具复验因沙箱阻止本机 Unix socket 而失败，原日志保留，允许本机 socket 后通过。
- 本机 Temporal Service 1.32.0 与 PostgreSQL 16.16 使用已有离线 Coding 夹具。普通根与分支回归在 `temporalio==1.37.0` 下通过 5 项。Coding 动态 DAG 在 `1.35.0` 下复用已完成的节点，未创建新 Coding 调用，Assembly 正常关闭并清理临时 Schema。
- 静态图在独立的临时服务上跨两个 Worker 通过 `temporalio==1.37.0` 验收，耗时 209.14 秒。原图写入两次，分支通过新审批只增加一次写入。重复提交返回原回执。源和分支均退休，Assembly 关闭，临时 Schema 按原证据清理。
- 同一 .73 wheel 在 SDK 1.35.0 和 1.37.0 上逐份核对并回放 224 份 History。两版结果逐行一致，原超时和拒绝记录保留在原目录。

验收范围为本机公共协议 3 的 Coding 分支和协议 2 的兼容回归。真实模型、Docker 原生 Runner、Session Turn 自身的分支、远端平台门禁继续按各自范围验证。

静态图冷交接的 Worker 日志出现 SDK 512 KiB 载荷预警，单条最大 912,986 字节。该组合的载荷规模与延迟仍需独立验收。
