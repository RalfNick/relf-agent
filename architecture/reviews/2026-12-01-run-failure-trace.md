# 子 Run 失败链与原审批拒绝诊断

原父 Run 在审批拒绝后通常只对外报告 `child_run_failed`。新版 SDK 的 `AgentRun.failure_trace()` 沿原 Local 或 Temporal 的持久记录输出每个关联 Run 的引用、成员与调用 ID、失败码及被拒绝的 Action ID。Temporal 沿父 History 明确记录的失败子 Run 展开。未记录具体子 Run 的 Local 历史可返回已失败的多个分支；只有取消记录时返回已取消的分支。单个 Run 内的节点仍可通过原诊断接口定位。

Local 嵌套回归发现，Team 在收尾时若已经读到拒绝的子 Run 为终态，旧的无共享状态路径仍可能再次调用选人策略。重复成员校验随后把错误报告成 `validation_error`。此次在 Team 策略前识别已观测到的失败或取消子 Run，保留正常的父级 `child_run_failed` 语义。真实 handler、审批、Action 和回执仍由原执行权威处理。

## 验收

- Local 实际提交一个嵌套交接，暂停时失败链为空。拒绝后重开 SQLite，恢复两级 `child_run_failed`、最内层 `approval_rejected` 及原 Action ID。重复拒绝返回原回执，零业务工具执行，跨 Scope 挂接拒绝。
- 源码和隔离安装各 156 项定向离线回归通过，12 项服务测试在离线阶段跳过。本机 Temporal Server 1.32.0／SDK 1.37.0 的交接组各 7 项通过，含嵌套拒绝、原审批回执、Worker 替换、三条失败链 History 回放及既有提交预检和审批成功。
- 上一轮对照实验保存的旧 SQLite 拷贝通过原 `RunRef` 查到原拒绝 Action，无需装配模型及工具。该探针首轮缺少 LocalEngine 必填的空 Provider 与 ToolRegistry，补齐测试装配后通过。另用隔离 wheel 重放旧普通和部署 Session History，队列不一致的负向探针仍拒绝。
- 诊断包版本为 `0.1.0a8+unified.20261201.1.failuretracediag`，SHA-256 为 `940c1c925860864ef33ebc1fc2813443b90685d0b0a261885ee8857498be7f8b`。514 个已安装产品文件与源码逐字节一致，四批对照夹具和两批冻结候选哈希通过。真实 Ubuntu 服务和应用侧展示另行验收。

[SDK 示例](../../docs/agent-api.md#inspect-a-failed-run-after-reconnecting)
