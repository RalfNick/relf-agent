# 当前交付

## 0.1.0a22

| 发行包 | 安装来源 |
| --- | --- |
| SDK `relf-agent==0.1.0a22` | [正式 PyPI](https://pypi.org/project/relf-agent/0.1.0a22/) |
| 资料助手 `relf-local-documents-example==0.1.0a22` | [GitHub Release](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a22)，精确依赖同版本 SDK |

### 安装 SDK

使用 Python 3.11–3.13。以下命令以 Python 3.12 为例，在新目录中执行。

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install relf-agent==0.1.0a22
python -m pip check
relf --version
```

确认 CLI 输出 `Relf-Agent 0.1.0a22` 后，按[快速开始](getting-started.md)运行离线示例。

### 安装资料助手

在已经安装 SDK 的虚拟环境中运行。

```bash
python -m pip install 'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a22/relf_local_documents_example-0.1.0a22-py3-none-any.whl#sha256=25e303e17bc89cf04ccc28ebcd7caf4b1952c67c16b672df395cfe78d9ff5e98'
python -m pip check
relf-docs --help
```

从同一 GitHub Release 下载资料助手 sdist，核对 SHA-256 后解压配置与示例资料。操作见[资料助手教程](../examples/local_documents/README.md)。

### a22 正式发布与安装验收

[同提交完整门禁](https://github.com/RalfNick/relf-agent/actions/runs/49495052767)在首次运行中通过全部 12 项作业。Python 3.11、3.12、3.13 的回归和安装检查通过，Ubuntu 七组远程契约通过。两组 Composition 总耗时 36 分 35 秒。


查看[发行说明](releases/0.1.0a22.md)和[同版本四份制品摘要](https://github.com/RalfNick/relf-agent/blob/v0.1.0a22/tools/unified_candidate_artifacts.json)。SDK 与资料助手应安装在同一环境中。

- **发布。** 2026-12-15 通过[只读预检](https://github.com/RalfNick/relf-agent/actions/runs/49505325811)、[TestPyPI 演练](https://github.com/RalfNick/relf-agent/actions/runs/49505446854)和[正式 PyPI 发布](https://github.com/RalfNick/relf-agent/actions/runs/49505912980)。两个索引的 SDK wheel 与 sdist 均与冻结原包逐字节一致。发布标签指向 `adb6da42c12a545d30b312f14bdb7c129c6eecea`。
- **独立安装。** 在 macOS ARM64、Python 3.12.7 上对两个索引分别使用独立的 wheel 和 sdist 环境。正式 PyPI 按版本号分别限定二进制包和源码包，核对安装报告中的下载摘要。四个环境均通过 `pip check`、SDK 导入、CLI 版本及帮助、离线审批、重复审批、跨进程恢复和重复提交验证。
- **资料助手。** GitHub Release 的 wheel 与 sdist 下载后均与冻结原包逐字节一致。另用空环境按[安装指南](installation.md)安装正式 PyPI SDK 和带摘要的 GitHub 资料助手 wheel，核对 `relf-docs --help` 及离线工单流程。未使用真实模型。

### a21 正式发布与安装验收

- **正式 PyPI 发布。** 2026-12-06 通过 Trusted Publishing 上传已验收的原始 SDK wheel 和 sdist。预检和发布作业均通过。[发布工作流](https://github.com/RalfNick/relf-agent/actions/runs/47587360462) · [PyPI 文件列表](https://pypi.org/project/relf-agent/0.1.0a21/#files)
- **制品核对。** 正式 PyPI 的两份 SDK 文件 SHA-256 与冻结清单一致。配套发布标签指向 `2e6ede54c17b40787bcbc6d2104b6c1c27e05a35`；该标签绑定的 12 个验收作业全部通过。[四份制品冻结清单](https://github.com/RalfNick/relf-agent/blob/2e6ede54c17b40787bcbc6d2104b6c1c27e05a35/tools/unified_candidate_artifacts.json) · [候选验收](https://github.com/RalfNick/relf-agent/actions/runs/47515321691/attempts/1)
- **正式索引安装。** 在 macOS ARM64／Python 3.12.7 的两个独立干净环境中，从正式 PyPI 分别安装 wheel 和从 sdist 构建安装。两条路径均通过 `pip check`、`import relf_agent`、`relf --help` 与 `relf --version`，模块和 CLI 版本均为 `0.1.0a21`。
- **配套安装和快速开始。** 在另一个新环境按公开安装命令从 PyPI 安装 SDK、从 GitHub Release 安装资料助手 wheel。`pip check` 和 `relf-docs --help` 通过；SDK 离线工单通过审批、跨进程恢复与同一 Run 的重复提交验证。资料助手的查询、审批和报告恢复使用回环模型夹具验证。

[安装与环境](installation.md) · [PyPI 发布流程](pypi-publishing.md) · [早期交付存档](https://github.com/RalfNick/relf-agent/blob/3ead6ec67c279162ced61928411e4d87c5d0f1c2/docs/current-delivery.md)
