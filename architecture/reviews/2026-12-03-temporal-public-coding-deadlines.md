# 公共 Temporal Coding Run 的绝对期限

公共部署协议 3 使用原 Registry 记录 `deadline_at`，并保留首次任务队列、发布与
原回执。绑定协议 22 支持 Agent／顺序 Workflow，绑定协议 23 支持所选父级编排。
父 Run 在原子请求投影阶段固定有效截止时间与执行身份。Worker 使用原 Workflow
类型，带期限的提交以版本化启动载荷选择期限行为。

过期根先完成原部署准入，随后关闭。模型与选择 Activity 的真实调用准入也复核截止
状态。启用原生工具的任务沿原 Action、Worker 和 Runner 记录停止证据，未知效果
继续保留原部署额度。回放使用记录的原 SDK Workflow 类型。

## 失败记录

- 原源码在登记前拒绝公共 Coding `deadline_at`。复现保存在 `red.log`。
- 实机首次完成过期 Agent 后，夹具把调用映射当成列表。按原 DTO 核对空映射与空
  子调用列表，保留 `source.log`。
- 丢失启动回复的验证已恢复并完成原 Run。首轮夹具直接比较 SDK 列表与本地元组，
  改用原 canonical 表示比较。原 `source-fixed.log` 与采集到的 History 已保留。
- 新 Worker 只接受版本化 Coding 期限启动载荷。缺少载荷时明确拒绝，RED 记录在
  `red-envelope.log`。
- 首次隔离安装复验读到了外层仓库的 pytest `pythonpath`。独立放置测试配置后，
  两套环境均校验实际导入来自诊断 wheel。首轮日志保存在
  `live-137-source-shadow.log`。
- 首轮在派发准入回执生成前读到了已登记的 Tool owner，尚无 `grant_allowed`。
  夹具改为等待原回执明确允许，40 秒调用方截止时间及后续业务断言保持原值。
  保留 `verified-137.log` 和该轮失败证据。
- 四层递归首次在同时回放旧 History 时达到固定的 110 秒截止时间，根 Run
  取消。保留原失败、四份 History 及时间线。四层启动记录中的截止时间一致，
  每层的期限父证明和 Coding 父证明均匹配实际 SDK 父执行身份。
  停止并行回放后，同包两版 SDK 串行复验均通过。110 秒业务截止时间和原断言
  保持原值。

## 本机验收

诊断 wheel 为 `0.1.0a8+nodesessiondiag.98`，SHA-256 为
`c5a36ae23852193719c83bbfc1d6cb3a22994f615b4843d1515c44b909e0d6cb`。
验证使用本机 Temporal、PostgreSQL 和确定性 Coding 进程夹具。日志、
原始 History 和 SHA 清单保存在工作树同级的
`framework-temporal-public-coding-deadlines/` 目录。
源码、wheel 与安装目录的 556 个 Python 模块一致。原候选四份制品和上一轮
`.97` 的 SHA-256 校验通过，原 Coding 执行／编排盘点 442 项逐项一致。
安装后 CLI 帮助通过，离线回归 289 项通过、50 项按服务条件跳过。
SDK 1.35.0 与 1.37.0 各通过七个公共实机用例，覆盖过期零派发、丢失启动
回执、在途工具到期和四层递归。已准入的在途工具取得停止证据后，零费用未知效果
仍保留原根额度。两版 SDK 按相同 SHA-256 清单各回放 386 份 History，结果
一致。清单包括 360 份既有记录、22 份本轮通过用例采集的记录，以及首轮递归
失败的四份记录。

[使用说明](../../docs/temporal-deployment-coding.md#为公共-coding-run-设置绝对期限) ·
[scoped Coding 树验收](2026-12-03-temporal-coding-tree-deadlines.md)

公共 Coding Session Turn 的证据见[独立验收记录](2026-12-03-temporal-coding-session-deadlines.md)。
Ubuntu remote-contracts 保持独立验收。
