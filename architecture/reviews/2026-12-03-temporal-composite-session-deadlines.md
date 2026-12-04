# Temporal scoped 复合 Session 的绝对期限

普通 scoped History Session 的图、Team 和动态 DAG 支持 `deadline_at`。Session Coordinator 按原 Turn 序号登记命令，启动该 Turn 的子 Run。复合 Run 通过现有期限 Workflow 将截止时间与原父执行身份传给后代。会话释放仍依据原后代执行和效果结算证据。[使用说明](../../docs/temporal-sessions.md#为-turn-设置绝对业务期限)

新版客户端使用 `submit_deadline_v2` Update，保留原 `submit_deadline` 命令载荷和 `session_submit` 回执。原 Update 曾将复合定义的拒绝登记在 History 中，故其旧处理规则继续生效。新版提交能恢复已接纳的原生期限 Turn。队列 Worker 需要先升级，已创建的 Session 可继续使用原 Ref。

## 验收证据

- 原 `.91` 缺少复合 Session 的期限接纳能力，保留回归的失败记录。对同一份含旧 Update 拒绝的 History，`.91` 可正常回放。History 中该 Update 返回 `validation_error`，没有发出启动子 Run 的命令。
- 新增外置 SQLite 测试的初始失败来自夹具注册和数据断言。按现有协议登记组件，使用 `RunSnapshot.result`，并按聚合消息的 `task` 和 `content` 字段校验。保留了首次失败日志。
- 本机 Temporal 服务上，SDK 1.37.0 与 1.35.0 各通过 7 项。覆盖图、Team、动态 DAG 的过期零派发、原回执重连、嵌套工具仍在执行时的会话占用、外置 SQLite 的根与成员回执，以及过期 Turn 保留既有数据。隔离安装回归在 `-W error` 下通过 140 项，38 项按服务条件跳过。
- 同一 wheel 和两版 SDK 分别逐份回放同一批 165 份 History，结果一致。包含原基线的 133 份和本轮两版 SDK 各保存的 16 份。所有 History 的 SHA-256 均通过核对。本轮专用 Temporal 服务已停止。
- 验收使用私有诊断 wheel `0.1.0a8+nodesessiondiag.92`。SHA-256 为 `d6c9a5a25ffd912becac20dd344ce3a7b66b8723ec6990f121f3d8adac5fa2f7`。源码、wheel、安装后的 556 个产品 Python 模块一致，`relf --help` 通过。271 个原 Coding Callable 指纹、`.91` 和四份原统一制品的校验均通过。

复合 Session 的公共部署路径与 Coding 使用原宿主期限。普通公共部署独立 Run 的后续工作有[单独记录](2026-12-03-temporal-public-deadlines.md)。外置数据验收覆盖本机 SQLite，远程数据库与此次候选的 Ubuntu 验收需独立取证。
