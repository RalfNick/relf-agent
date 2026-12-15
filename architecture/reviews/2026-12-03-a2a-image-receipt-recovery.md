# A2A 1.0 图片任务接纳回执恢复

同时启用 `enable_image_input` 和 `enable_native_receipts` 时，
LocalEngine／SQLite 与 TemporalEngine 在 Inbox 记录原请求摘要、执行权威摘要和
接纳指纹。原图片和提示词仍由原 Run 持有。Local 的权威摘要绑定执行数据库和
Scope。Temporal 绑定实际 Namespace UUID、Registry 和 Scope。
[接入](../../docs/http-events.md#delegate-with-native-a2a-submission-receipts)

`relf/GetTaskByMessage` 通过原 SQLite 命令回执、scoped Workflow 只读 Query
或 public Registry 与原 Workflow 核对指纹。成功时返回原 Task 当前状态。
查询期间 Inbox 保持原样。已接纳的 Task 无需再次提交或执行。只有入箱信封、
执行权威已更换或原接纳不可见时，查询返回未找到。使用同一 Message ID 重新
发送原图片仍可完成旧信封的回执。其他执行适配器可沿用已完成 Inbox 回执。

## 验证

- 修复前，Local 在原提交成功而 Inbox 完成失败后返回 `-32001`。修复后
  冷重启找回原 ID。回归验证查询不补写 Inbox，修改预算后仍可查原 ID，
  替换图片遭拒，其他数据库中的同命令无法冒充原接纳。旧信封原样保留。
- 本机 Temporal 覆盖 scoped Agent、静态图和 public deployment Agent。
  任务均经过原接纳与查询，模型夹具各调用一次。初次测试中的缺失工具和图
  Release 装配错误已在夹具纠正，原失败日志保留。产品包未重新打包。
- 隔离安装组 380 项通过、31 项按环境跳过，另有 2 项独立 starter 未入选。
  同包实际 Temporal 组 66 项通过、2 项按环境跳过，覆盖已有文本／数据、图片、
  原审批恢复和公开 Registry 验证。
- 三份新 Run History、一份新 Registry History 及四份归档 History，按同一
  SHA-256 清单通过 temporalio 1.35.0 和 1.37.0 回放。
- 同包实际 PostgreSQL 16.16 组 15 项通过。使用另一连接覆盖文本与图片，
  分别验证 Inbox 完成前后的原 Task 查询及仅执行一次。
- 诊断 wheel `0.1.0a8+nodesessiondiag.115`，SHA-256
  `1ea27fa0f345cc3b721e29f07805e9e410a9d3f28a27500fa295291f2a087d8c`。
  571 个 Python 模块在源码、wheel 和隔离安装中逐字节相同。

验收日志和诊断 wheel 位于工作树同级的 `framework-a2a-image-receipts/`。
四份统一候选制品的原哈希均已核对。临时 Temporal 和 PostgreSQL 已关闭。
新增验证在本机执行，Ubuntu
`remote-contracts`、跨宿主生产与真实模型图像质量仍需独立证据。
