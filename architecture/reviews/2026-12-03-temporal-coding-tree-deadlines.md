# Temporal scoped Coding 树的绝对期限

Scoped binding 23 的图、Team、动态 DAG 和递归成员可指定 `deadline_at`。
原 Registry 固定截止时间和提交回执。父 Run 用原子请求摘要和实际父执行身份
传递有效截止时间。显式宿主期限更短时，以该层更早的时间为准。
[使用说明](../../docs/temporal-coding-orchestration.md#为-scoped-coding-树设置绝对期限)

原父子 Workflow 类型保留。新版 Worker 通过启动载荷选择基于原 Workflow 的期限
行为并传播至后代。旧队列 Worker 无法派发带新载荷的 Run。未指定期限的 Run
复用原构造和调度方法。

过期根首先取得原 Registry 与 namespace 准入证据，以便原证据链结算。
到期停止新派发，待停止的已启动子 Run 继续占用原预算，直到得到实际停止证据。
原 Action、调用 owner 和原生围栏沿原流程恢复。静默未执行与未知效果保留原语义。

## 失败与诊断

- 原安装包 `.96` 拒绝 scoped Coding 编排期限，原回归失败保留。
- 首次嵌套测试的顺序 Team 按成员排序选择了普通叶子。更正夹具名称后覆盖外层
  Team、内层 Graph 和实际 Coding 叶子，保存原失败日志。
- 首次隔离安装复验在 teardown 暴露 Worker poller 已停而 Runner 仍需要验证原
  执行树的问题。失败与已有 History 原样保留。组合测试在 Worker 仍运行时调用
  原 Runner 关闭。
- 串行复验的失败 History 记录了已经批准及下发的 Tool Activity。原 18 秒夹具
  等待在 32 秒业务截止前结束，未观察到原生派发。后续夹具直接在同一业务截止前
  判定派发是否已开始，32 秒期限和业务断言保持原值。

## 本机验收

- 源码的五项实机回归通过。
- 诊断 wheel 为 `0.1.0a8+nodesessiondiag.97`，SHA-256 为
  `9f361d1f2db5a90048525bef5a89c8b3d94e28618cffae2227aa835880f66044`。
  源码、wheel 和隔离安装的 556 个产品 Python 文件一致，CLI 帮助通过。
- 同一隔离安装包使用本机 Temporal 和 PostgreSQL 串行验证。Temporal SDK
  1.37.0 和 1.35.0 各通过六项实机用例，覆盖过期根、递归停止、正常完成
  和未指定期限的图。原 `.96` 的未指定期限图另有一项实机对照通过。
- 两版 SDK 对相同 SHA-256 清单各回放 360 份 History，结果一致。包括先前
  的 338 份、新候选实机验证的 20 份，以及 `.96` 对照组的两份。
- 隔离安装回归通过 340 项，48 项按服务条件跳过。271 项原 Coding Callable
  指纹、`.96` 和四份原统一候选制品通过核对。

本批只验收 scoped Coding。公共 Coding 的证据见[后续验收](2026-12-03-temporal-public-coding-deadlines.md)。
Coding Session 的调用方期限及本候选的 Ubuntu remote-contracts 仍需独立验收。
