# HTTP 编排图片提交验收

`A2AApplication` 和 `LocalA2AService` 都可为宿主固定的顺序 Workflow、静态图、
Team 或动态 Workflow 开启 `enable_image_input`。宿主配置与 SDK 共用图片定义校验。
静态图需要声明读图节点，Team 和动态 Workflow 需要声明读图成员。Agent Card
通过原内嵌图片扩展公布媒体类型、图片个数和 HTTP 请求字节上限。

请求采用新的 Task 消息和既有 `messageId`。Inbox 保存原请求摘要和回执，原 Run
保留图片快照。设置 `enable_run_controls=True` 可从根 Task 发现实际审批所有者，
再对返回的 `ownerTaskId` 提交原 Action 控制。Temporal 使用相应编排模式的
已启用 Release 和队列。

## 验收记录

- Local 和真实本机 Temporal 上分别通过五种定义的 A2A 验证。覆盖原 Run 已接受但 Inbox 回执未写、重连后补回执、重复请求、替换图片的身份冲突、定位原审批所有者和重复批准防止重复工具调用。用例使用 ASGI 传输访问原 JSON-RPC 客户端与服务。
- 真实回环 HTTP 验证原生 Agent 和静态图图片提交、SSE 与事件补读。另一个用例关闭旧 Local HTTP 进程并启动新进程，通过原消息和审批恢复 Team，验证业务数据库只有一条写入记录，以及宿主关闭后无执行线程残留。
- 源码与隔离安装各通过 100 项，另有两项已有共享 Inbox 与进程失联用例依赖 PostgreSQL，因本机未配置服务而跳过。使用 Temporal CLI 1.9.1／Server 1.32.0 和 temporalio 1.37.0。
- 同一组 10 份 History 在 temporalio 1.35.0 和 1.37.0 上回放通过，包含本批五个根 Run、三个拥有原审批的子 Run，以及历史原生 HTTP 图片与纯文本动态 Workflow。比对审批前后两个模型 Activity 的同一原图。顺序 Workflow 汇总阶段的模型 Activity 无图片。
- 隔离诊断 wheel 版本为 `0.1.0a8+visionhttpdiag.1`，520 个 Python 模块与构建暂存源码一致。SHA-256 为 `538498a5442ef50303041c10d6cd21a69a71fec07fc7f5dea63600880fb1d140`。wheel、History 文件及双 SDK 日志位于 `dist/framework-a2a-vision-orchestration-verification`。

首次验证中，Temporal 聚合状态在子 Run 批准后尚未更新，夹具过早断言根结果。
另一个静态图夹具使用默认输出映射，得到按节点包装的结果。复验改为通过
HTTP 观察终态，并给静态图声明显式输出映射。保留初次套件与定向复现的
`framework-a2a-vision-orchestration-source/pytest.log` 和
`framework-a2a-vision-orchestration-target/pytest.log`。

本批使用离线模型夹具。编排 Session 的带图轮次、真实视觉模型质量及
面向共享 PostgreSQL 服务的该组合仍需单独验收。
