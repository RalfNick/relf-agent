# Temporal A2A 1.0 任务列表

scoped 和公共部署共用 A2A `ListTasks` 入口。原 Registry 按认证 Scope
提供独立根 Run 地址，原 Workflow 查询提供状态、修订和时间。详情查询使用
已观察的执行 epoch 和修订。状态在排序和详情之间改变时，整页重新观察一次。
所有查询沿既有权限、请求期限与响应字节预算执行。

Workflow 使用确定性的 `workflow.time_ns()` 投影已采纳修订的更新时间。
时间投影与 Registry 查询均不写入新的 Workflow 命令。Scoped 已预约
但未成功启动的条目和已经超出 History 保留期的条目不会出现在列表。
Session Turn 和托管子 Run 不属于独立根目录。

## 验证

- 初始红测确认 Temporal Engine 缺少可用的根 Run 列表。首个 .104 实机包
  中，Temporal SDK 拒绝在查询阶段首次导入查询模块。将纯查询投影在
  Worker 初始化时加载后，真实 scoped 和公共部署场景通过。原 .104 包、
  `red.log` 和 `install-temporal.log` 保留。
- Scoped 实机回归验证两名调用方、精确过滤、更新后重排、跨 facade 游标、
  产物可选和既有终态计时。目标根 History 在同包回放。源码夹具验证 Scope
  拒绝、缺失 Run 和两阶段读取时的修订变化。
- 公共部署用同包完成 A2A 0.3 与 1.0 双 HTTP 宿主重启。1.0 场景验证空
  Registry、重启后读取原待审批 Task，以及读取退休后的原产物。每种协议
  均只有一次业务写入，原 Run 与 Registry History 回放成功。
- 上一轮 .103 安装包的四份原 History 逐份核对 SHA-256 并由同一 .105 包
  在 `temporalio==1.37.0` 下离线回放成功。第一次离线探针传入了错误的
  Registry Workflow ID，其输出保留。修正为发布记录中的原始地址后四份均通过。
- 最终诊断包 `0.1.0a8+nodesessiondiag.105` 的 SHA-256 为
  `e152f65aafa5ccb94ed3f8ba5f533d907959dd86af043b37bc125de918929a70`。
  源码、wheel 和安装目录的 564 个 Python 模块逐字节一致。选定隔离回归
  205 项通过、20 项按环境跳过、2 项自行构建 starter 测试未入选。
  两轮实机分别报告 3 项通过、1 项可选环境跳过，以及 scoped 专项 4 项通过。
  这两轮的 scoped 用例有重叠。测试启动的 Temporal、PostgreSQL 和宿主均已停止。

完整日志位于工作树同级的 `framework-temporal-task-list/`。每页要读取
当前 Scope 下的状态摘要，详情限制在当前页与预读项。大目录生产负载、
一般多轮续接及 Ubuntu `remote-contracts` 仍需单独验证。

[接入和分页语义](../../docs/http-events.md#list-native-a2a-tasks)
