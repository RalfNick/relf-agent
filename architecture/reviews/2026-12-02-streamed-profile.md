# 声明式模型增量验收

Local 与 Temporal 的异步 Profile 可用内置 `streamed` Provider 包装一个已注册的流式 Provider。展示开关仍使用原 `stream_updates` 策略。Run、Action、审批与事件游标沿用各自后端的执行权威。

- TOML 装配 Chat Completions，JSON 装配 OpenAI Responses。两种格式均通过本机 HTTP 服务提供模型 SSE 和受审批的 HTTP GET 工具。两种后端重开装配后，从原游标读取余下片段并保留原审批。重复批准返回同一回执，工具执行一次。
- Local 装配覆盖同步及异步 Provider 工厂、非法声明预检、清理失败后同一实例重试、关闭顺序，以及未登记的借用资源。同步入口在创建执行数据库之前拒绝流式 Provider 的异步装配要求。
- 首次回环及首次扩大测试各留存一项失败。两个 Temporal 夹具共用默认 Scope，命令登记 Workflow 留在第一组已关闭的队列。第一次调整 Scope 注入位置也被固定装配边界拒绝。最终让每个场景在 Builder 固定自己的 Scope，再启动 Worker 并等待服务端看到该 Worker 轮询。同一场景重开沿用原 Scope 与队列，业务等待期限保持不变。

最终源码和隔离 wheel 在本机 Temporal Server 1.32.0、SDK 1.37.0 上各通过 280 项测试且无跳过。两份新 Profile History 和两份原 SDK 直连 History 使用同一份文件分别在 SDK 1.35.0 与 1.37.0 回放，均通过。Chat 与 Responses 包装器身份与上一个诊断包一致。

首个本地诊断包只改了构建元数据，CLI 仍显示基础版本。最终诊断包同步构建元数据、Python 版本常量和 CLI 输出，使用版本 `0.1.0a8+unified.20261201.1.streamedprofilediag.2`。核对了 wheel 内全部 516 个 Python 文件，源码与打包暂存树之间仅有包版本常量的差异。

最终 wheel 的 SHA-256 为 `ed4b7811dfcd26366bbe1789df329f509a5637d5b36bcea8930f1ee359c98854`。真实模型质量与 Ubuntu `remote-contracts` 沿独立验收记录。

[配置用法](../../docs/agent-stream-updates.md#在-profile-中启用模型增量)
