# 离线交互式诊断

使用包含 `interactive` 模板的 RELF 安装包。这个 POSIX 示例不需要模型密钥或外部服务。它读取生成的 `project/cache.status`，询问测试环境，并在批准后把诊断登记到独立的本地 SQLite。每条命令都可以在新进程中执行。

## 诊断、澄清和批准

```sh
relf init diagnosis --template interactive
cd diagnosis
python -m agent_app start --command-id diagnosis-1
```

首条结果包含 `ref.run_id`、提交回执及 `waiting_input` 的原待办。记录 Run ID、待办的 `pending_id` 和 `target_digest`。以后都使用同一工程、同一数据库及原工厂版本。

```sh
python -m agent_app inspect RUN_ID
python -m agent_app events RUN_ID --limit 100
python -m agent_app reply RUN_ID PENDING_ID staging --digest INPUT_DIGEST --command-id answer-1
python -m agent_app inspect RUN_ID
```

事件以 NDJSON 输出，保留最后成功消费的一条 `cursor_token`。回复后，检查 `waiting_approval` 中的环境与诊断摘要。用该待办的 `action_id` 和 `digest` 批准。

```sh
python -m agent_app approve RUN_ID ACTION_ID --digest APPROVAL_DIGEST --command-id approve-1
python -m agent_app inspect RUN_ID
python -m agent_app events RUN_ID --after-cursor LAST_CURSOR_TOKEN
```

完成状态是 `succeeded`，结果中的 `registration_id` 对应 `.ralf/runs.sqlite.registrations.sqlite` 的一条业务登记。使用相同命令 ID 和原参数重试提交、回复或审批，可取回原回执。查询或读完一页事件只消费观察结果。原游标绑定 Scope 和 Run，下一次读取从最后已消费的事件之后开始。

## 恢复和取消

```sh
python -m agent_app resume RUN_ID
python -m agent_app cancel RUN_ID --command-id cancel-1
```

`resume` 用于进程中断后推进原 Run。登记已提交但框架还没收到结果时，恢复按原效果键查询记录并采纳原回执。缺少证据时遵循原未知效果契约，保留等待核验状态。取消是单独的耐久命令。等待输入或审批时取消可阻止后续登记，已发生的写入由原效果核验处理。[恢复指南](recovery-guide.md)

维护源码生成的 `agent_app` 在 `start` 和 `resume` 时通过 `AgentRun.wait_for_control()` 取得状态及实际待办。`inspect` 可查看当前待办，取消后仍可查原事件。Local Coordinator 限制同库单所有者，请等前一条命令退出再重连。CLI 可通过 `--db` 指定另一份数据库，参数应放在子命令前。保留原数据库和 `project/` 根目录用于已接受任务的恢复。

## 替换组件

在 `agent_app/runtime.py` 替换离线 Provider 或工具工厂。登记使用框架传入的原 `effect_key`，并提供只读核验函数。实际业务工具需要验证其幂等、核验和权限契约。改变 Provider、工具或资源绑定时为新的 Run 定义新版本，旧 Run 继续使用原工厂。[Agent API](agent-api.md) · [持久用户输入](user-input.md) · [交互架构](../architecture/viewpoints/interactive-agent-and-coding.md)
