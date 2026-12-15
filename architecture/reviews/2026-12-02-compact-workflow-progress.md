# 紧凑读取当前 Workflow 进度

`AgentRun.workflow_progress()` 原先每次刷新都读取完整诊断，其中可能含模型消息、节点执行快照和工具回执。本次把同一视图移到执行权威读取边界。使用者在附接原 Run 后仍调用相同 API。[进度接口](../../docs/static-workflows.md#重连后查看图节点进度)

## 执行与兼容

- Local 在一次原存储事务中核对 Scope 和 Release，只投影当前图及其已登记子调用。只读核对每个实际查询的子 Run 归属，沿用原资源关闭和 Scope 校验。SQLite 仍按现有 Store 契约读取相关 Run 记录。
- Temporal 的当前 Worker 用同一个 scoped 状态查询检查 Release，并只返回节点进度元数据。客户端检验 Run、Release、字段和节点边。旧 Worker 返回原状态格式时走兼容诊断读取，再核对原 Release。
- 附接、原控制接口及诊断 API 延续现有契约。本次修改位于观察路径。原纯 History 指纹保持，原进度字段及事件游标保留。

## 验收范围

两项初始反例分别确认 Local 刷新仍依赖完整诊断，以及 Temporal 旧状态未经过明确兼容查询。复验覆盖 Scope 和 Release、错误格式响应、当前 Worker 查询、跨 Worker 重连及已采纳备用分支。测试的较大载荷来自合成只读 Tool 回执，节点发布结果为整数。

## 响应大小

同一终态 Temporal Run 的完整诊断和进度响应使用相同 JSON 序列化方式测量。两节点图含一条跳过分支和一条较大回执的已完成分支。完整诊断为 120,036 字节，进度响应为 901 字节，只发出一次查询。两条路径所用的 Release 相同。

## 结果

- 源码和隔离 wheel 各通过同组 403 项回归。两项依赖实际 PostgreSQL 的既有测试条件跳过。逐项核对 JUnit 标识和结果一致，源码与安装环境的响应字节数一致。本机 Temporal Server 1.32.0 已关闭。
- Temporal SDK 1.35.0 和 1.37.0 使用同一隔离 wheel 回放同批 174 份 History，包含 166 份已有记录和 8 份本轮新增的根及工具子 Run 历史。逐文件哈希及两版日志对照通过。
- 确认 535 个 Python 模块匹配当前源码与诊断版本。wheel `0.1.0a8+nodesessiondiag.56` 的 SHA-256 为 `124193cff915f6cf96597cfb92d65254073e4678a4ebc470ef69871a3086ae40`。CLI、依赖、Ruff、格式、Git 空白及原统一候选四份制品哈希校验通过。
