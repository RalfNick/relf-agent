# Claude Agent SDK 只读 Runner

`ClaudeReadOnlyRunner` 是可选的 Local SDK 预览。一次执行由原 RELF Tool Action 批准、预留额度并持久记录启动许可。Worker 只读取宿主显式交付的文本快照，同时由原 DockerSandbox 管理容器生命周期。

## 装配

宿主安装基础 `relf-agent`，使用已打开的 `DockerSandbox`。为沙箱准备可信 Linux 镜像，固定镜像 ID，将同一份 RELF wheel 与 `relf-agent[claude]` 安装到镜像的 `/usr/local/bin/python`，并按供应商分发许可在 `/opt/claude/claude` 放置明确版本的 CLI。额外依赖固定为 `claude-agent-sdk==0.2.189`。Worker 先核对 SDK 版本和 CLI 的 `--version`，再构造 SDK 客户端。[固定 SDK 发行](https://pypi.org/project/claude-agent-sdk/0.2.189/) · [现有沙箱装配](sandbox.md)

```python
from relf_agent.claude_readonly_runner import ClaudeReadOnlyRunner
from relf_agent.delegated_coding import register_coding_tool

runner = ClaudeReadOnlyRunner(
    opened_sandbox,
    documents={"notes.txt": "Approved diagnostic data"},
    model=model_name,
    cli_version=installed_cli_version,
)
register_coding_tool(tools, runner, name="diagnose")
```

将 `diagnose` 授予原 Agent。先用 `AgentRun.wait()` 找到外层待批项，再按原方式批准、拒绝或取消。Runner 和借用的 Sandbox 分别由宿主关闭，先处理原 Run 及 Runner，再关闭 Sandbox。更换镜像、CLI、模型或快照须提交新 Run。

## 权限与恢复

- Worker 禁用内置工具和设置源，只注册一个严格 MCP 快照读取工具。启用 CLI 的最小启动模式，关闭 hooks 和会话持久化。路径是宿主选定的逻辑文件名，读取在内存字典内完成。每批最多 16 个文件、合计 16 KiB，未登记路径直接拒绝。DockerSandbox 沿用只读根文件系统、临时工作区、无网络、无宿主挂载和非特权用户。
- 输入随固定 Worker 参数进入容器，拥有 Docker 控制权限的宿主可读取。交付快照只放经过选定、可供诊断的数据。
- SDK 返回最终文本并关闭连接之后，RELF 还需核对原容器已停止并退役，才采纳输出和读取计数。断线、超时或输出无效保留原 Action 的核验状态。显式取消沿原停止门禁推进，可以在停止已确认时结束 Run，同时保留未知的外部效果。
- 冷恢复仅定位并退役原容器，或复用已持久化的原证据。若启动许可已记录而容器暂时不可见，状态保持待核验。请求摘要不一致的容器不接管。原任务不会自动重启。

Local 离线夹具覆盖 SDK 断线、拒绝、取消、关闭重试和冷恢复。下面的端到端门禁额外使用实际 SDK、CLI 和 Docker，模型回复仍来自回环夹具。[SDK 固定版本接口](https://github.com/anthropics/claude-agent-sdk-python/blob/v0.2.189/src/claude_agent_sdk/types.py) · [Claude CLI 参数](https://code.claude.com/docs/en/cli-reference)

## 固定版本离线端到端

已验证组合为 Linux ARM64、Python 3.12.15、Claude Agent SDK 0.2.189 和同一 SDK wheel 内的 Claude Code CLI 2.1.332。Linux ARM64 的 SDK wheel SHA256 为 `7e89e56f968a2f2b09e1a86cb66a937f004fc33948faad66425df847b07c5769`。先把固定 SDK 及依赖和待测 RELF wheel 放进本机构建目录的 `wheelhouse/`，记录 SHA256。本次从本地缓存加载 Python Linux ARM64 基础镜像 `sha256:739ba32ae445e8d58f3d90feb85f83bebc8346f8dd280fa1eb5848f4ff1ed163`。[官方 SDK wheel 校验值](https://pypi.org/project/claude-agent-sdk/0.2.189/#claude_agent_sdk-0.2.189-py3-none-manylinux_2_17_aarch64.whl)

把 `tests/fixtures/claude_offline.Dockerfile` 作为构建目录下的 `Dockerfile`，并复制同目录的 `claude_offline_backend.py`。构建时指定已核验的本地镜像和 wheel 文件名：

```sh
DOCKER_BUILDKIT=0 docker build --network=none --pull=false \
  --build-arg RELF_BASE_IMAGE="$LOCAL_PINNED_PYTHON_IMAGE" \
  --build-arg RELF_WHEEL="$WHEEL_FILENAME" \
  -t relf-claude-offline ./build-context
export RELF_CLAUDE_OFFLINE_IMAGE="$(docker image inspect relf-claude-offline --format '{{.Id}}')"
export RELF_CLAUDE_OFFLINE_SOCKET=/absolute/path/to/docker.sock
python -m pytest -q tests/test_claude_readonly_docker.py
```

镜像内的回环夹具核验模型可见工具清单、允许工具结果和越界拒绝文本。固定 CLI 向模型转交拒绝文本时会省略 MCP 错误标志，RELF 还核对 Worker 的拒绝计数。取消测试等待实际 CLI 已发起回环请求，再检查原容器停止、退役和 Run 终态。

## Temporal 与图编排

将已经过上述门禁的固定镜像用于 Worker，显式注册同一只读能力：

```python
from relf_agent.claude_temporal import register_temporal_claude_tool
from relf_agent import ToolExecutionOwner
from relf_agent.temporal_activities import TemporalRuntime

register_temporal_claude_tool(tools, runner, client=temporal_client)
runtime = TemporalRuntime(
    providers=providers,
    tools=tools,
    journal=postgres_effect_journal,
    tool_execution=ToolExecutionOwner(version="claude-readonly-1"),
)
```

为单 Agent 使用 `runtime.manifest`，图编排使用 `runtime.orchestration_release`。Worker 使用已初始化的原 PostgreSQL EffectJournal 和原 Temporal Client。History 决定审批、唯一派发、父子取消和结果采纳。Activity 读取原 Workflow epoch 的控制状态，取消后先停止并核验 Sandbox，再报告原容器的停止回执。父 Run 的 `quiescent` 表示已完成原子任务和额度的收尾；回放使用已记录的 Action 和效果回执。

设置本机专用测试服务的 `RELF_CLAUDE_TEMPORAL_ADDRESS`、`RELF_CLAUDE_POSTGRES_DSN` 和上述两个镜像变量后，运行 `python -m pytest -q tests/test_temporal_claude_readonly_service.py`。Ubuntu `remote-contracts` 沿原候选独立验收。

## Worker 失联后的停止与恢复

新 Release 可以为上述注册显式传入 `recovery_journal=postgres_effect_journal`。先初始化该日志，并在 `TemporalRuntime` 使用同一实例。替换 Worker 连接同一 PostgreSQL 数据集、Temporal namespace、Docker daemon 和原私有租约目录，使用固定的工具实现、镜像、模型和快照。原 Release 仍可按既有方式回放和运行。Docker 宿主或原 daemon 不可达时保留待核验状态。

替换 Worker 等待原 Activity 超时、原 Tool Action 为 `outcome_unknown` 后，使用原 `reconcile(query=True)` 读取收据或退役原容器。已有原 Worker 回执时可以恢复该回执。没有回执时，先显式取消原 Run，再查询。同一次控制请求应复用原 `command_id`：

~~~python
await engine.cancel(run_id, command_id="cancel-original")
# 等原 Action 进入 outcome_unknown 后查询。重复发同一个命令会返回原回执。
await engine.reconcile(run_id, action_id, command_id="recover-original", query=True)
~~~

恢复 Activity 只获得原容器的退役权。它核对原 History 的派发身份和完整请求摘要，取得原容器租约，确认停止后先写 PostgreSQL 原生证据，再删除容器。容器退役后即使 Worker 再次失联，下一次查询也能使用该证据提交原执行结束回执。普通临时缺失或身份不匹配时依然保留原核验义务与额度。启用此能力的 Action 用原生查询确认，操作员填写的结果不能代替原生停止证据。原任务始终只派发一次。

## 真实模型验收

真实模型冒烟使用相同固定 Linux SDK／CLI 和原只读 Worker，向 DeepSeek Anthropic Messages 兼容端点发送合成快照，要求准确读出随机标识并报告缺失文件被拒绝。测试使用独立且有出站网络的临时容器，生产 `DockerSandbox` 保持原网络隔离配置。凭据使用现有 `DEEPSEEK_API_KEY`，或在 `ANTHROPIC_BASE_URL` 为该官方端点时使用 `ANTHROPIC_AUTH_TOKEN`。[DeepSeek Anthropic Messages 说明](https://api-docs.deepseek.com/guides/anthropic_api/)

2026-11-29，Linux ARM64 上的 `deepseek-flash` 单例通过，Worker 报告一次允许读取和一次拒绝，模型复现了快照中的随机标识和拒绝标记。

~~~sh
RELF_CLAUDE_LIVE_IMAGE="$RELF_CLAUDE_OFFLINE_IMAGE" \
  python -m pytest -q tests/test_claude_readonly_live.py
~~~
