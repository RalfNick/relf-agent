# ToolSource Temporal 回执验收

`AdapterContractSuite(role="tool-source", profile="temporal-receipts")` 使用显式
提供的 Temporal Client 和持久 EffectJournal。T05 在第一次批准之前更换
Worker，验证拒绝、原提交、审批重放和单次工具调用。T06 在业务提交后注入
响应丢失，更换 Worker 后沿原 Action 与效果键核验。History 采纳结果并确认
EffectJournal，单次工具调用和单次业务提交均由独立 SQLite 台账证实。
[接入指南](../../docs/tool-source-adapter-contracts.md#使用-temporal-验证)

探针复用原 TemporalEngine、Activity 和 History。旧 Worker 停止并退出后
才启动第二个 Worker。取消检查时，先停止实际 Worker，再关闭 fixture。
测试在同一宿主的专用队列、Scope 和本机服务运行。已终态的 Run 仍可查询，
因此探针读取原 History 直接回放。

## 验证结果

- 隔离安装包在实际 Temporal 和 PostgreSQL 上通过 59 项相邻回归，其中包括
  T05、T06 和取消清理。用同一安装包和 temporalio 1.35.0 补验新模块，
  4 项通过。两批均零跳过。所有临时服务已退出。
- 保留拒绝、批准与恢复对应的三份原 History。相同序列化字节和 SHA-256
  在 SDK 1.35.0 和 1.37.0 上各回放一次，均成功。三份历史分别包含
  21、44 和 47 条事件。
- 源码与隔离安装相邻回归各 691 项通过、22 项按配置跳过。初次运行的 HTTP 与 MCP
  回归被沙箱阻止绑定环回端口，允许环回后通过。首次真实服务诊断曾等待
  底层 Workflow 自然结束并超时，之后改用原 History 回放。均保留日志。
- 诊断 wheel `0.1.0a8+nodesessiondiag.123` 的 SHA-256 为
  `a4324067e63c63d7b8b624b00f71eb7b610eb7707690c7313a2107a3b56c034f`。
  核对源码、wheel 与隔离安装目录中的 578 个产品文件，诊断版本号按构建
  配置替换。旧十套 profile 摘要逐项一致，两组统一候选原制品和 .122
  诊断包通过原校验清单。
- 目录外安装 CLI 验证了未配置服务只列出 T05 和 T06，以及 Local
  `receipts` 离线四项通过。

日志、原 History 和诊断 wheel保存在工作树同级的
`framework-temporal-tool-source-contract/`。跨宿主故障、Ubuntu
`remote-contracts` 部署门禁、生产工具和外部采用需要各自的验证证据。
