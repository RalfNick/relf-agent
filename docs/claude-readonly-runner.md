# Local Claude Agent SDK 只读 Runner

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

本批使用离线 SDK 与 Docker 控制夹具验证允许、拒绝、断线、取消及冷恢复，并在独立环境安装 wheel 后复验。当前验收范围是 Local 的离线只读配置，实际 Claude 模型、实际镜像的权限与停止矩阵，以及 Temporal 接入各有独立门禁。[SDK 固定版本接口](https://github.com/anthropics/claude-agent-sdk-python/blob/v0.2.189/src/claude_agent_sdk/types.py) · [Claude CLI 参数](https://code.claude.com/docs/en/cli-reference)
