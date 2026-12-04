# 公共 Temporal Coding Session 的绝对期限

公共协议 4 的原 `session_submit` 命令固定 `deadline_at`。Coordinator 从同一
原始意图启动原 Workflow 类型，带期限的 Coding Turn 使用版本化启动载荷。
启动证明同时核对实际 SDK 父执行身份、原请求和原 Registry 预留。子 Run 继承
父级有效截止时间与原父执行证明。

已经过期的 Turn 取得原回执后停止派发。已启动的 Action 由原执行历史收集
原生停止及效果证据。未知效果继续占用会话与部署根额度。旧绑定保留原启动和
回执路径，新的期限使用已发布标志和对应源码清单。

## 本机验收

- 原源码在登记前拒绝 Coding Turn 的调用方期限，复现保存在 `red.log`。
- 首次在途用例已观察到原工具停止、未知效果与原会话占用。普通成功夹具仍
  等待拥有的 Assembly 完整关闭，触发夹具总等待超时。保留 `live-137.log`
  和当时的 Coordinator／Run History。复验保留原接收 Worker，按未结算
  会话的关闭契约验证，45 秒业务截止时间保持原值。
- 扩展回归发现两项旧 SDK 父身份夹具缺少 `workflow.time_ns()`。同一组用例
  在 `.98` 复现，补齐确定性时钟后二者在 `.98`／`.99` 各通过两项。
  真实 Redis 用例首次受沙箱 Unix socket 绑定限制，授权本机私有 socket 后
  定向复验通过。原输出保存在 `install-session-suite.log`。
- 源码五个已过期 Turn 用例通过，覆盖 Agent、顺序 Workflow、静态图、Team、
  动态 DAG。重连取回原 Turn 和原回执，变更或省略期限得到幂等冲突。
- 本地诊断 wheel 为 `0.1.0a8+nodesessiondiag.99`。SHA-256 为
  `9844cd20d724ca5e207e57135f12573b9aa7970e28835dde39e39b9aab5c78cd`。
- 源码、wheel 和安装目录的 556 个 Python 模块相同。原 Coding 执行／编排
  盘点 442 项一致，上一轮 wheel 与四份统一候选制品的原哈希一致。
- CLI 帮助通过。隔离安装离线回归 205 项通过，38 项按服务条件跳过。
- 扩展 Session 回归重跑 871 项通过、225 项按服务条件跳过。真实 Redis 子用例
  在同一包上通过。
- 同一 wheel 在 Temporal SDK 1.35.0 与 1.37.0 上各通过七项本机实机用例。
  丢失原启动回执后，重连取回同一 Turn 和 Run。子 Run 继承原截止时间与父
  执行身份，原 Turn 退休后会话可接纳下一轮。在途用例验证零费用未知效果仍
  保留原会话和根额度，关闭返回 `CloseIncomplete` 并保留原恢复数据。
- 两版 SDK 按同一 SHA-256 清单各回放 418 份 History，结果一致。包括既有
  386 份、本轮通过用例采集的 30 份和首轮关闭超时前采集的两份。
- 证据目录为工作树同级的 `framework-temporal-coding-session-deadlines/`。

Ubuntu remote-contracts 保持独立验收。

[SDK 使用](../../docs/temporal-sessions.md#为-turn-设置绝对业务期限) ·
[公共 Coding 独立 Run](2026-12-03-temporal-public-coding-deadlines.md)
