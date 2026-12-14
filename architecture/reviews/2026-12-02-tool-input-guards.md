# 按工具校验实际入参

`ToolRegistry.guard(name, guard)` 在普通工具登记后绑定版本化的纯规则。使用 `ToolInputGuard.validate_input(spec, arguments)` 读取已解析参数与固定工具定义。被拒绝的提案在创建审批及 Tool Action 前失败。Local 图直接调用普通工具也经过同一校验。实际派发复核原规则和参数，并由原执行权威管理审批、预算和效果回执。

规则的 JSON 配置与校验方法登记到原工具身份。复制工具描述并手工填入该登记字段会被拒绝，Registry 合并保留实际登记。规则收到独立副本，修改副本无法改写原指令。资源与会话型判定依旧使用原宿主授权接口。[扩展指南](../../docs/harness-guards.md#工具入参校验)

## 本机数据库和首轮失败

使用相同隔离 wheel、本机 Temporal 1.32.0 与 PostgreSQL 16.16，验证未显式给定数量的调用补入默认值并被拒绝。PostgreSQL 中对应 Scope 的效果记录数为零。可接受调用在等待人工批准时同样为零，批准后只采纳一笔效果回执。两条真实服务 History 均已保存。

早期试跑分别遇到 Temporal 写测试未装配效果日志、夹具把布尔意图当列表计数，以及两个新的 Worker 队列共用了同一测试 Scope。补齐原要求，独立 Scope 后恢复。较宽回归发现旧 Responses 测试将原响应快照与目前返回的 `ModelResponse` 直接比较。旧 `.44` wheel 可独立复现，按现有解析契约修正断言，原失败均保留。

## 对齐参考

用安装后的 OpenAI Agents SDK 0.26.1 运行同一个数量上限和批准场景。显式开启审批前 Tool guardrails 后，两条探针都通过。拒绝场景未写入，允许场景在审批前后校验并写入一次。SDK 校验器在省略数量时看到 `{}`，适配夹具按函数默认值还原为 7。RELF 校验器直接收到已补齐的 `{"quantity":7}`。这项探针比较所选纯规则与审批行为。[OpenAI Agents SDK Tool guardrails](https://openai.github.io/openai-agents-python/guardrails/#tool-guardrails)

## 最终验收

- 源码与同一候选的隔离安装包各通过同一组 **231 项**，其中 **11 项工具入参专项**。两轮均启用了本机 Temporal 和 PostgreSQL，零跳过。专项覆盖审批前拒绝、显式批准、实际派发复核、Local SQLite 重开、直接图 Tool 节点、规则漂移、异步误配、自行构造规则元数据和两种 Temporal 决策采纳模式。
- Temporal SDK **1.35.0** 和 **1.37.0** 各成功回放同一批 **70 份 History**，含 64 份历史和本轮 6 份。两轮回放逐文件 SHA-256 一致。
- 本机诊断包为 `0.1.0a8+nodesessiondiag.45`，SHA-256 为 `3e7a2ba981930feb8dc1074bc58a037a12ba420eeb0289a4057be1ee3daaa309`。530 个 Python 模块匹配工作源码与诊断版本，安装元数据含一致版本，`pip check`、Ruff 和 Git 空白检查通过。原统一候选四份制品哈希一致。
