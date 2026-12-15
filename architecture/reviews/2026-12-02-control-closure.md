# 取消后的审批与核验

Local 子 Run 被取消后，原审批 Action 仍在持久记录中。若父 Run 尚未刷新，
SDK 原先可能把这条已经关闭的审批作为下一项操作返回。Temporal 中，
停止了的父 Run 与仍等待审批的子 History 也可能短暂并存。

Local 状态投影从关闭的 Run 移除普通审批及澄清。Local 和 Temporal 的 SDK
待办查询沿原父子关系隐藏停止分支的审批及澄清。诊断保留 Action，
原命令继续返回已登记的回执。已发生但回执未知的写入仍可用原 Action 核验。
离线交互 starter 的 `start` 和 `resume` 直接使用
`wait_for_control()` 返回的实际待办，`inspect` 可查看当前状态。
[SDK 语义](../../docs/agent-api.md#wait-controls-and-reconnect) · [离线练习](../../docs/interactive-starter.md)

| 验证 | 结果 |
| --- | --- |
| 同组选中回归 | 源码 133 项及单独运行的 Local HTTP 1 项通过；隔离安装 134 项通过。使用本机真实 Temporal Server 1.32.0、Python SDK 1.37.0，警告按错误处理 |
| 取消与原回执 | SQLite 重开后原子审批仍可审计，原迟到请求复用关闭回执；已执行的未知写入按原 Action 核验，业务只写一次 |
| 真实父子取消 | 原生 Temporal Graph、Team 和嵌套 Run 撤下审批、零写入、释放预留额度，并通过 History 回放 |
| 等量 History 复验 | 安装包对同一批 10 份原父子 History 在 SDK 1.35.0 和 1.37.0 均通过 |
| 准确 wheel 的交互模板 | 正常审批、提交后回执丢失、等待输入时取消、等待审批时取消四项通过 |
| 写入补偿 | 原评测的 RELF 五个固定场景通过，最终状态、写入顺序和业务回执内容与上批一致；独立 Run 各有自己的效果键 |

诊断 wheel 版本为 `0.1.0a8+unified.20261201.1.controlclosurediag`，
SHA-256 为 `95071bad0c5c45e03e0ce2e8b730d99faa1c15344f7d9081db3bcd435cda7780`。
两项修复前失败保存在本地 `framework-control-closure-red.log`。
两批冻结制品共 8 份通过原校验，原写入补偿评测的输入散列通过核对。
验收使用本地离线业务模型与回环服务。
