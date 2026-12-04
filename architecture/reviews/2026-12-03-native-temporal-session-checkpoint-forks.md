# Temporal 原生模型历史的检查点分支

源 Run 已在 History 中固定该 Turn 入场时可见的模型发布。分支 Coordinator 从同一检查点证据包取这段发布，检查 Scope、数据资源、namespace、原绑定与目标身份，再随已有 Session ancestry 下发。源 Turn 的发布时点晚于该快照，因此分支输入只包含源 Turn 之前已发布的消息。使用原 Session、成员路径、Agent 声明与 Provider 续接身份算出源流，保留每段工具调用、回执和续接原文。

每段继承记录带原 stream、记录数和摘要。模型输入校验处理继承前缀，再校验目标自己已发布的记录。外置读写按目标流核对物理修订、CAS 和回执。目标不回写源流，之后的业务成功由原 Session Coordinator 发布。目标换绑后使用新绑定修订，继承仍受检查点证据包、历史流和 Context 预算约束。

公共 Registry 4 使用新的 native checkpoint 发布字段固定受影响模块。普通 Session 与既有分支沿用原协议及原设置。保持 Local 和 Temporal 各自的执行权威；本批修改仅涉及 Temporal 分支。

## 保留的失败

- `.78` 在实际 Temporal 上拒绝模型原生 Session 分支，`red.log` 记录原拒绝。
- 初次实现的 History-only 测试在 executor 图验证处拒绝新 lineage。第二次实现的 Context Activity 只收到声明、lineage 与模型 frame，最初错误地要求完整 Turn admission 字段。分别保留 `source-fast.log`、`source-next.log` 和诊断 History，修复针对各自实际传输契约。

## 隔离安装与恢复

- 冻结安装包 `relf_agent-0.1.0a8+nodesessiondiag.79-py3-none-any.whl`。SHA-256 为 `9f2ec15863279e4f25767f93a6f7908f0d8a04a14d053ff70bfc9a51cb434819`。551 个 Python 模块在产品源码、wheel 和隔离安装中逐字节一致，`relf --help` 通过。
- 受影响模块 317 项通过、137 项跳过。Coding 的 271 个 Callable 指纹与 `.78` 一致。原 `.78` wheel 与四份原统一制品分别通过 SHA-256 核对。
- 会话用例验证完整的工具消息和续接内容、取回重复提交及审批回执、等待审批时切换 Worker、在新会话提交后续 Turn，以及源和目标的 SQLite 物理修订。动态用例从计划版本 0 建立分支；采用离线 deterministic Provider，并在真实本机 Temporal 上执行。
- 源码的 History 托管、SQLite 受管理 Context 与公共 Registry 4 用例通过。安装包的 SDK 1.37.0 scoped 静态图、SQLite 与动态 DAG，以及 SDK 1.35.0 scoped 静态图和动态 DAG 均通过。
- 同一安装包的 SDK 1.37.0 公共 Registry 4／SQLite 场景在 299.74 秒内通过原 360 秒门槛，含 Worker 切换、原回执、原容量退役和后续 Turn。分别解码实际分支的 Model Activity 与 SQLite 读取快照，核对目标只读取自己的物理记录，模型前缀与源已发布 envelope 完全一致。
- 核心隔离回归以 `-W error` 运行，137 项通过、10 项跳过。远端 CI、PostgreSQL 及真实 Provider 的续接质量仍待验收。

## 精确 History 核对

Temporal SDK 1.35.0 和 1.37.0 均使用 `.79` 回放同一 SHA-256 清单的 353 份 History。298 份来自既有验收，45 份来自本批 scoped 用例，10 份来自本批公共 Registry 4。两版逐条输出一致。1.35.0 的既有清单以 160／138 分段复核，保留原诊断日志。实际模型前缀的独立核对也通过。

本批证据保存在本地 `dist/framework-native-session-fork/`，原历史、失败及制品继续保留。
