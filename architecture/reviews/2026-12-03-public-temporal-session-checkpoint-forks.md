# 公共 Temporal Session Turn 的检查点分支

公共 Registry 4 记录目标 Session 的分支命令和原始意图，预留前核对源业务 Run 已退役、Scope、SDK 执行实例、绑定和发布摘要匹配。普通 Session 打开和并发分支通过同一 Registry 排除目标地址争用。分支命令占用命令登记容量，首个 Turn 则通过既有 Session 准入申请业务容量。

目标 Coordinator 在 Activity 中从真实 SDK 执行实例读取历史，核对原分支命令，然后保存快照。资源不足时保留 Coordinator 已采纳的 Turn 与原回执。用相同命令重试后，从已保存的快照启动原 Turn，继续使用现有启动证明、审批和退役。后续 Turn 通过普通会话流程运行。

新发布的能力标记覆盖新增证据模块的源码摘要。分支 Coordinator 与首个子 Run 使用独立 Workflow 类型。两个类型由包级 Worker 和回放入口选择。业务准入、原效果和批准继续由原 Run 与 Registry 4 各自持有。

## 诊断记录

- 原 `.75` 安装包的首次试验使用公共夹具默认的 3 秒 Activity 期限，普通 Session Turn 先超时。为本次新场景固定采用 20 秒 Activity 期限后，原包到达分支入口并返回不支持。
- 首轮开发目录验收期间有产品模块仍在编辑，源码摘要与已经发布的运行身份不同，固定 Worker 拒绝执行。后续从固定源码快照运行，静态图容量和重启路径通过。
- 两次快照试跑的 pytest 配置从上级工作区加入了原 checkout 的导入路径。独立复制 pytest 配置后，测试从预期快照导入。原失败日志保留在 `dist/framework-public-session-fork/`。

## 隔离候选

- `relf_agent-0.1.0a8+nodesessiondiag.76-py3-none-any.whl`，SHA-256 为 `b02230c956b73ae2033bca56100faca75f8b9b41310e171ec50a44c2d8efd498`。
- wheel 的 14 个本批产品模块与源码逐字节一致，`relf --help` 可运行。隔离回归 293 项通过，3 项跳过。另有 1 项 Registry 回归通过，覆盖未退役源拒绝以及普通打开／其他分支争用同一目标的拒绝。
- 全量 Coding Callable 清单与 `.75` 一致。原统一候选的 4 份制品重新核对 SHA-256，均通过。

## 实际服务与回放

- SDK 1.35.0 的公共静态图与退役 DAG 通过 2 项。SDK 1.37.0 通过相同的 2 项公共场景和 2 项 scoped 回归。两版均观察到常规 Turn 占满名额、分支返回原容量等待回执、Worker 实例更换后按原命令启动、重复审批结果一致、源节点调用未重复，以及分支退役后返还名额。静态图的后续 Turn 读取分支自身的会话历史。
- 两版 SDK 的公共分支 Coordinator History 各记录一次原快照 Activity。静态图之后启动一个普通 Turn，退役 DAG 只启动首个分支 Turn。测试的 Worker 和 Registry 清理已确认。
- SDK 1.37.0 的既有独立分支与普通 Session Turn 共用 Registry 4 场景通过 1 项。
- 同一 wheel 在两版 SDK 分别回放同一份 SHA-256 清单中的 244 份 History。236 份为历史版本记录，8 份来自新公共场景的源 Run、分支 Coordinator、分支 Run 和 Registry。回放结果一致。
- 验收在本机 Temporal 服务运行。Coding Session、外部会话数据、模型原生会话历史和 Ubuntu 远端验收仍未覆盖本批分支。
