# ToolSource 扩展契约验收

`AdapterContractSuite` 和 `relf-check-adapter` 新增 `tool-source` 角色。
`core` 检查选定工具的注册、无效或保留参数拒绝、批准、拒绝以及重开原
SQLite Run 后的命令重放。`receipts` 补充业务提交后丢失响应的场景，检查
原 Action、效果键和预算，并通过原核验器采纳已提交的回执。
[使用指南](../../docs/tool-source-adapter-contracts.md)

检查在受控 fixture 上运行。fixture 提供固定业务值或结果 Schema，并审计
真实调用和效果。报告只保存固定状态码、计数和身份摘要。准备阶段取消时
排空原准备任务并关闭其资源；关闭失败保留同一个 owner，供原 Suite 重试。
新增角色不改变旧八套检查的摘要。

## 验证

- 最终源码 345 项通过、5 项按环境跳过。隔离安装完整相邻回归 644 项通过、
  5 项按环境跳过。独立安装目录的 CLI 分别返回未配置三项、core 三项通过、
  receipts 四项通过。
- 同包在本机 PostgreSQL 和 Temporal 下补验 A2A 相关用例，22 项通过、
  零跳过。临时服务均已关闭。
- 独立 SQLite 工具台账验证实际效果单次提交、丢失回执后原核验一次。
  另使用原生 A2A 适配器和进程内 HTTP 应用验证动态 Task ID 及已提交回执。
  首轮 A2A 夹具定位到固定预期值无法描述新生成的 Task ID，补齐结果
  Schema 后通过。更换审计证据中的效果键会令验收失败。
- 取消准备和关闭失败后的重试都验证了原资源仅按其生命周期清理。返回
  空 fixture 的用例保留未验证状态。
- 最终诊断 wheel `0.1.0a8+nodesessiondiag.122` 的 SHA-256 为
  `90ef28f9e5f068ec088b8aac739aba6c71b18e3d705875d26f1d0ff90907b296`。
  574 个 Python 模块在源码、wheel 和隔离安装目录间逐字节一致。四份原
  候选包的哈希及前一诊断包已保留。旧八套检查与 .120 的摘要逐项匹配。

本地证据和诊断包位于工作树同级的 `framework-tool-source-contract/`。
本角色的认证范围是 Local；Ubuntu `remote-contracts`、第三方生产服务和
外部独立采用继续验收。
