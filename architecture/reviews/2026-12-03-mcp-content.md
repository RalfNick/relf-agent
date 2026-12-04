# MCP 资源与提示模板

`MCPContentSource` 将资源、资源模板和提示目录接入原 HTTP／stdio 传输，
分页始终由原 Session 消费。读取前检查对应能力。固定条目可以通过原
ToolSource 和 Profile 装配为只读工具，沿用原 Action、审批、预算和回执。
资源 URI 与模板名称来自宿主声明，提示消息保持为数据。
[接入指南](../../docs/mcp-http.md#读取-mcp-资源与提示模板)

## 验收

- 实际 stdio 与本机回环 HTTP 覆盖只声明资源和提示能力的服务、
  不透明分页游标、能力缺失、重复游标、固定 URI 校验和模板参数。
  声明式内容 Source 通过原工具策略校验。
- Local 在资源审批处重开原 SQLite，重复提交返回原 Run，重复批准
  返回原回执。原资源读取与提示获取各派发一次。在实际 Temporal 上
  更换 Worker 后继续原审批，原资源读取一次，History 可回放。
- 源码和诊断 wheel 的相邻回归各 **217 项通过、11 项按服务配置跳过**。
  连接本机 Temporal 后，源码与安装的所选组各 **8 项通过、7 项跳过**。
  首轮跳过的 7 项依赖 PostgreSQL 写效果日志，补验见下方。
- 安装包连接实际 MCP Python SDK 1.30.0 的 FastMCP 服务，在 stdio 与
  持久 Streamable HTTP 上完成同一资源目录、模板目录、具体 URI 读取、
  提示目录与提示获取。临时服务已退出。
- 同一批 **23 份 History** 在 temporalio 1.35.0 和 1.37.0 上全部回放，
  逐份事件数与 SHA-256 一致。包括本批资源工具的原 History 以及前批
  留存的 22 份编排 History。普通 stdio、普通 HTTP 与持久 HTTP
  工具源的配置身份在 .133 与 .134 之间逐字节一致。
- 诊断 wheel `0.1.0a8+nodesessiondiag.134` 的 SHA-256 为
  `24cc81554f0ef2ba1a28780f272574ef6d93efa597d3a07915e2f0d836a14f73`。
  源码、wheel 和隔离安装目录核对了 581 个产品文件。两组原统一候选
  及 .133 wheel 通过原摘要校验。

日志、原 History、互操作夹具与诊断包保存在 `dist/framework-mcp-content/`。
资源订阅、通知驱动刷新与跨宿主生产组合继续独立验收。

## 原写效果用例补验

继续使用同一个 .134 wheel，核对了原 SHA-256 和 **581 个产品文件**。
源码与隔离安装串行使用 Temporal Server 1.32.0、temporalio 1.37.0 和
PostgreSQL 16.16，各运行同一组 **15 项，全通过**。这包括首轮跳过的
全部 7 个写效果场景和新增内容读取用例。原 pytest 选择、超时和
`-W error` 保持原值。

每轮从 7 个独立的业务 SQLite 台账读取原效果键，逐一与 PostgreSQL 的
原写记录核对。两轮均得到 **7 笔业务写入、7 个原效果键、7 条已采纳回执**。
原测试分别核对了 JSON、POST SSE、提交后丢失回执、GET 续接成功和失败、
会话复用，以及 OAuth 与续接组合。两个数据库实例与对应 Temporal 服务
均已停止。

从停止后的安装轮 SQLite 副本导出了 **9 份原 History**。其中 7 份来自
写效果场景，2 份来自读取场景。temporalio 1.35.0 和 1.37.0 对同一批
History 均通过回放，逐份事件数与 SHA-256 一致。原 SQLite 摘要不变。
第一次导出按 Temporal 的关闭状态筛选，遗漏了业务已结束但仍保留查询
能力的工作流。改按原工作流类型和队列筛选，保留首轮日志。

测试日志、回执审计及启停证据位于
`dist/framework-mcp-content-postgres/`。该批验证覆盖本机原服务组合。
