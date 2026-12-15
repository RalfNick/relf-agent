# MCP 原调用进度

HTTP 与 stdio Transport 可显式要求标准 MCP 进度。只有启用
`StreamUpdatePolicy` 的原 tool Attempt 会申请进度标识。匹配原标识、
符合数值约束并递增的通知被投影为 `tool_delta`，保留 `progress` 和
可选 `total`。POST 响应中断后，原 GET 续接沿用原标识。
[接入指南](../../docs/mcp-http.md#展示-mcp-原调用进度)

异步接收端保留最新待发布数值，原传输线程继续处理回执。源调用关闭时
结束原展示任务。事件仅用于观察，工具效果继续沿原回执与执行权威结算。
[MCP 进度规范](https://modelcontextprotocol.io/specification/2025-11-25/basic/utilities/progress)

## 验收

- 本机 HTTP 夹具校验实时进度、GET 续接后的数值去重、无 Attempt 或
  关闭进度时的请求，以及慢发布者取消后的原工具回执。
- Local SQLite 重开和 Temporal Worker 更换后，原审批继续有效，工具
  只调用一次。测试在收到原增量事件后才放行业务回执。
- 源码和隔离安装的相邻回归各 **279 项通过、10 项按服务配置跳过**。
  实际 MCP Python SDK 1.30.0 对 stdio 和持久 Streamable HTTP 均
  发出可读取的标准进度，工具正常返回原回执。官方 SDK 夹具首次调用
  持久 HTTP 时缺少调用 Scope，校正夹具后通过，原失败保留。
- 使用本机 Temporal Server 1.32.0 和 PostgreSQL 16.16，源码及隔离
  安装各通过 **21 项**。两边均沿用 7 个原效果键，产生 7 次预期业务写入，
  7 条效果记录均为 `adopted`。
- Temporal SDK 1.35.0 和 1.37.0 均回放了同一份新增进度 History 和
  9 份历史 MCP History。两边的 History SHA-256 和事件数一致。
- 以默认设置生成的 HTTP 和 stdio MCP 清单，与上批诊断包逐字节一致。
- 本批诊断 wheel `0.1.0a8+nodesessiondiag.135` 的 SHA-256 为
  `313cd0ee50310625ae6d4fc366281538a9fed890ff112f7273092e595c6f64bc`。
  原源码、wheel 与隔离安装共核对了 582 个产品文件。

日志、夹具、History 和诊断包保存在 `dist/framework-mcp-progress/`。
跨宿主、Ubuntu 门禁与高吞吐场景继续独立验收。
