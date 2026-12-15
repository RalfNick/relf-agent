# 父级验证的公共检查入口

同一份版本化 `ParentCompletionInspection` 供 Local／Temporal SDK、Local
CLI 和显式启用的 HTTP 扩展使用。按规划修订返回阶段、裁决、来源摘要、已
采纳的证据 ID 及原验证子 Run。未配置策略时返回空值，选中策略后可在验证
开始前看到空的阶段列表。

Local 读取原 SQLite Run 记录。Temporal 用独立 Query 读取原 History
状态，保留现有诊断 Query、执行命令、阶段过渡和已发布的执行权威。CLI
读取现有 SQLite 快照。HTTP 在原 Scope 下返回同一摘要，允许宿主独立
开启。原任务、候选、工具内容和反馈保存在授权原记录中。服务审计使用
既有带密钥的引用记录操作。

## 验证范围

先行测试复现了 SDK 缺少检查方法和 HTTP 选项未注册。实现后的首轮 HTTP
夹具误用异常属性，并将现有跨 Scope 拒绝写成 HTTP 403。最终夹具使用
现有 `rpc_code` 和 HTTP 401 契约。源码定向复验覆盖新的查询、审批中的
子 Run、Worker 更换、接受和拒绝，离线额外核对旧纯 gate 和模型验证。

源码首轮 201 通过、1 个旧 Local 取消夹具失败。夹具将一次可操作控制观察
当作取消终态，碰到带核验义务的 `cancelling`。改用原 1 秒终态等待，
再检查终态观察和原核验义务。原失败保留，修正后的 Local Runtime 套件
在源码及隔离 wheel 各 36 项通过。安装组整轮 202 项通过；两端以整轮和
修正复验清单合计各覆盖 202 个相同用例，无跳过。

隔离 wheel `0.1.0a8+nodesessiondiag.14` 的 SHA-256 为
`0dbfb89b499ab12b970a2700e9653e39d494d5dec488f35b86b93c609576d359`。
525 个包文件逐项核对，依赖检查通过。实际安装的 `relf` 在同一原
SQLite Run 上输出文本及 JSON 摘要。HTTP 覆盖 Local／Temporal，
Local 样例还核对默认关闭、跨 Scope 拒绝、脱敏审计和错配 Run 响应。

SDK 1.35.0 和 1.37.0 上回放相同的 69 份历史，逐份核对原始摘要。两轮
本机测试服务正常关闭。现有 Coding 组合方法指纹与上一诊断包一致，冻结
目录的 8 份原制品均通过原 SHA-256 核对。

运行记录位于 `dist/temporal-integration-20261126/framework-parent-completion-inspection-*`，
隔离安装和对照报告位于 `dist/framework-parent-completion-inspection-final/`。

使用方式见[SDK 和 CLI](../../docs/parent-completion.md#查看验证阶段和裁决)
和 [HTTP 扩展](../../docs/http-run-controls.md#inspect-parent-verification)。
