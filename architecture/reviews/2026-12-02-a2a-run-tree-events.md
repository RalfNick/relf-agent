# 通过 A2A 续读受管理的 Run 树

A2A 宿主可用固定的 `run_tree_authority_locator` 开启 `tasks/treeEvents`。
每页读取原权威的已提交事件。Python 客户端按原顺序重建根到来源的 Run 路径及
逐行游标。运行中的树可以持续轮询，取消观察只停止读取。Local 图中在父 Run
记录的事件沿用节点 ID，子 Run 沿用各自的事件序号。
[接口及配置](../../docs/http-events.md#follow-a-managed-run-tree)

服务验证 Scope、原根 Run 的 Release 和游标中的原父事件。客户端验证每个事件的
Scope、来源、连续序号和页末游标。字节限额只返回可容纳的前缀，重连续读其余记录。
子 Run 的发现使用现有的观察器。Local 和 Temporal 仍各自推进和记录原 Run。

## 本机验收

- 源码和隔离安装各运行同组 134 项，零失败、零跳过。通过真实回环 HTTP、
  SQLite 重开、原 Temporal Service 下 Worker 替换、父子 History 回放及既有
  PostgreSQL 审批、核验和取消回归。环境为 macOS ARM64、Python 3.12、
  Temporal Server 1.32.0、Temporal SDK 1.37.0 和 PostgreSQL 16.16。相同隔离包
  使用 SDK 1.35.0 在真实 Service 通过原运行树与远端 Worker 替换两项专项。
- 同一诊断 wheel 使用 SDK 1.35.0 和 1.37.0 各回放 170 份既有 History。
  两版使用相同输入清单，逐份核对事件数及 SHA-256，回放结果一致。
- 专项覆盖仅消费分页前缀后重连、伪造根与子游标、跨 Scope 拒绝、停止空闲跟读、
  篡改远端页及字节限额。首个红灯复现为 A2A 宿主缺少配置入口。另保留两次
  夹具失败。空闲取消前尚有缓冲事件，回环 HTTP 假模型也错误地把嵌套成员输入
  按顶层消息解码。修正后最终两组验证沿用原期限。
- 诊断 wheel 为 `0.1.0a8+nodesessiondiag.34`，SHA-256
  `7f0867e788a1c9ba4e3c973e6a5850bf82eb0a99fa6d1e5df1d0314913c5e2c3`。
  529 个产品文件在归一化诊断版本号后与源码及安装目录逐项匹配。原四份冻结
  制品摘要、普通发布与 Coding Worker／纯回放指纹比对均通过。

本轮证据在 `dist/framework-http-tree-final/` 与
`dist/temporal-integration-20261126/framework-http-tree-*/`。远端跟读采用 RELF
JSON-RPC 分页，跨服务委托的事件由各自服务提供。跨宿主及 Ubuntu 验收继续独立记录。
