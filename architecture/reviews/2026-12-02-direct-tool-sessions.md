# 普通图工具的 Session 和公共部署准入

普通 Tool 图可以用现有的 Session 和部署节点开关。宿主认可原异步节点登记或普通工具图能力；图定义、ToolRegistry、Session 数据、效果日志和执行端口仍使用既有配置。[接入](../../docs/temporal-managed-nodes.md#在-session-中运行普通工具)

工具子 Run 准备并核对原参数后创建原审批。History／外置树沿原 SessionRef 和 Turn 归属恢复，工具子 Run 只观察原会话并接收绑定后的工具参数。根结果在结算后发布，完整效果保留在原 Action 和日志中。部署中的根额度随原 Registry 和证据回执退休。

## 失败记录

- 改动前，组合开关硬性要求 NodeExecutorRegistry，普通 Tool 图即使已显式启用也无法选择 Session 或节点部署。保留原构造失败记录。
- 第一轮外置会话的两个断言把结构化 `content` 当转义字符串匹配。实际保存内容是 JSON 对象，原 Tool 执行与会话发布已成功。更新测试以核对实际完整记录，并核对原效果日志与取消后的版本。首轮日志保留。

## 回放和制品

- Temporal SDK 1.35.0、1.37.0 分别对同一份逐文件 SHA-256 清单回放 122 份 History，包含 101 份既有记录和 21 份本轮记录。新记录覆盖 Session、原根与工具子 Run、取消和部署 Registry。两轮输出逐行一致。
- 对照上一诊断包，普通无 Session 工具图和已有 NodeExecutor History Session 的完整 Release JSON 均一致。
- 本机隔离 wheel 为 `0.1.0a8+nodesessiondiag.50`，SHA-256 为 `0a512a3ac142dd5f941fe9cd6eb0e665093b894300d9835834881f656e8d28da`。532 个 Python 模块匹配当前源码及诊断版本。CLI、依赖、Ruff、Git 空白及原统一候选四份制品哈希检查通过。

## 最终服务回归

源码专用环境和隔离安装各通过同一组 135 项，零跳过，其中 10 项覆盖普通 Tool 会话与部署。两项上一批 PostgreSQL 专项按原独立验收记录保留，本批使用本机真实 Temporal Server 1.32.0、独立 SQLite 业务台账、SQLite 效果日志和外置 SQLite 会话。测试服务已关闭。

普通和公共部署的 History／外置会话均验证 Worker 更换后重连、原审批命令去重、会话串行占用、成功发布投影结果及取消释放。四组会话均各有一次原写入和完整的 `adopted` 回执。独立公共部署验证根和工具子 Run 的原封存证据，成功后归还根额度。
