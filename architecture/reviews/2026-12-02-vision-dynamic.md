# 动态 Workflow 图片路由验收

独立根 `DynamicWorkflowSpec` 的 `image_members` 固定可接收原图的直接 Agent。
平面计划和动态 DAG 都通过已有的受管理子 Run 投影图片。规划器及验证器的任务
输入为 `VisionInput.text`，可以访问已完成节点的业务结果。保留选中成员的原
文本或 JSON 节点输入，模型请求按原审批状态读取图片快照。Temporal 通过
`enable_vision_dynamic_workflows` 发布独立的 `dynamic_vision_protocol=1`。

## 运行与回放

- 在两种运行后端验证平面计划和动态 DAG。第一轮先由文本成员执行，验证器请求重规划，第二轮将图片交给受许可的成员。更换 Worker 或重开 SQLite 后，原审批可以继续，两次批准返回同一回执并且工具只执行一次。
- 已派发的读图成员无法通过修改计划改派。DAG 测试随后接受对输出 Schema 的合法修订，并在重连后按原命令查回修订回执。新提交相同命令时，原图返回原回执，替换图片产生幂等冲突。
- 源码和隔离安装使用本机 Temporal CLI 1.9.1／Server 1.32.0、temporalio 1.37.0，各通过 145 项。另有两项需要 PostgreSQL EffectJournal 的已有动态补偿用例跳过，本机测试未配置该服务。
- 同一组 16 份 History 在 temporalio 1.35.0 和 1.37.0 均通过回放。包含平面计划与动态 DAG 各 6 份以及历史顺序、静态图、Team 和上一批 wheel 生成的纯文本动态 DAG。检查读图成员批准前后两个模型 Activity 携带同一组原图，管理规划 Agent 和普通工作成员的启动请求及模型 Activity 无图片。
- 诊断 wheel 为 `0.1.0a8+visiondynamicdiag.1`，构建包中的 520 个 Python 模块与构建暂存源码一致。wheel SHA-256 为 `9bd1c454681ed3cdcb7969a125259cbbf3ecd9b23d675f80aef22eeb5bbdcbb4`。wheel、History 哈希和回放日志保存在 `dist/framework-vision-dynamic-verification`。

首次 Temporal 测试以本地异常文本匹配拒绝修订，服务端返回通用拒绝提示导致
断言失败。原日志保存在 `framework-vision-dynamic-source/pytest.log` 与
`framework-vision-dynamic-target/pytest.log`。复验使用原审批、版本和合法修订
回执核对实际行为。首次回放时误选了普通 Workflow 定义文件，原日志保存在
`replay-135-wrong-fixture.log` 与 `replay-137-wrong-fixture.log`。最终回放使用
上批 wheel 真实产生的 History。

本批使用离线模型夹具。真实视觉模型质量、编排 Session 图片入口及媒体保留治理
仍待实现或验收。
