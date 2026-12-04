# 已完成模型响应的 Schema 拒绝

函数式结构化结果在严格模式下校验失败，或纠正耗尽后仍不合规时，适配器已经收到完整回复。原实现将包装器的 `provider_error` 与传输失败交给同一个分支。Local 停在 `waiting_reconciliation`。Temporal 终止 Run，但原 Model Action 和额度仍保留未知状态。

SDK 继续以 `ProviderError` 报告拒绝。Local 和 Temporal 接收适配器的明确拒绝证据，在原 Model Action 持久化 `output_schema_mismatch` 和已知用量。证据只包含拒绝原因和用量，模型的不合规输出、工具参数及提案不进入决策。用量可知时计入完成的物理请求，纠正耗尽时合计全部已收到的响应。`model_response_recorded` 先于 `decision_rejected`，Run 以 `provider_error` 结束，原执行额度按完成的模型 Action 结算。

读取超时及纠正请求超时仍记录原模型尝试未知。Local 进入 `waiting_reconciliation`，Temporal 的 Run 报失败并保留未知额度。Temporal 沿现有 Activity 结果与 History 处理拒绝，续接协议也使用原模型回执，无需新 Workflow 命令。

## 验证

- 变更前用真实本机 Temporal 与 Local 对照。严格模式与纠正耗尽在三个执行配置中共复现 6 项失败，首次读取超时、纠正读取超时对照共 6 项通过。修复后验证 Local SQLite 重开、Temporal 原生执行和续接模式。
- 使用原比较脚本、相同夹具和三套已安装框架复验。历史报告中的 48 项行为一致。仅 6 项旧等待状态断言因修复而改变，逐项证实 Run 失败、原尝试完成、释放占用并结算一个执行额度。三端请求记录和库存查询次数与历史一致。[原始对照](../../docs/structured-output-comparison.md)
- 同一组四份新的拒绝 History，加上过去的纠正成功和取消两份 History，在 `temporalio` 1.35.0 和 1.37.0 均完成回放。两次读取的 History SHA-256 逐项一致。
- 源码和隔离安装在真实本机 Temporal 1.32.0 上各通过 13 个测试模块、254 项，无失败或跳过。保留先前中断、失败与日志。第一轮夹具等待长期存续的 Temporal Workflow 结束，已改为使用 Run 快照并回放已提交 History。首次独立安装有两个子进程因 `pytest` 未装入隔离测试环境而失败，补足测试依赖后整组复验通过。

诊断 wheel 为 `relf_agent-0.1.0a8+unified.20261201.1.schemarejectiondiag.1-py3-none-any.whl`，SHA-256 为 `db0e559726bd96819e61feed1310e5677704311505cc293695c3300b51307f9b`。这次更改后的包装器方法具有新的 Release 指纹。需要继续执行旧绑定的 Run 时使用原匹配实现。此轮验收针对历史回放和新 Run 的拒绝收口。
