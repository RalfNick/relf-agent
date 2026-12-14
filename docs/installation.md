# 安装与环境

使用 **Python 3.11–3.13** 和独立虚拟环境。下面以 Python 3.12 为例，可换成 `python3.11` 或 `python3.13`。本地离线示例使用 SQLite，无需模型密钥或外部服务。

## 从正式 PyPI 安装 SDK

在空目录下执行。发布文件见[正式 PyPI](https://pypi.org/project/relf-agent/0.1.0a21/)。

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install relf-agent==0.1.0a21
python -m pip check
relf --version
```

预期输出 `Relf-Agent 0.1.0a21`。Python 导入名为 `relf_agent`，命令行入口为 `relf`。接下来按[快速开始](getting-started.md)跑通本地审批与恢复。

## 从 GitHub Release 安装资料助手

先按上面安装 SDK，再在同一虚拟环境中安装 [GitHub Release](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a21) 提供的资料助手 wheel。下载链接中的 SHA-256 用于核对原包。

```bash
python -m pip install 'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/relf_local_documents_example-0.1.0a21-py3-none-any.whl#sha256=1e1217800eaa1e412cf6ec0ba971945f04c9a5a95732e38e80684391ed691b85'
python -m pip check
relf-docs --help
```

按[资料助手教程](../examples/local_documents/README.md)准备配置和示例资料。发布文件与测试结果见[当前交付](current-delivery.md)。

## 添加可选依赖

在同一虚拟环境中按需安装 extras。例如，`python -m pip install 'relf-agent[pdf]==0.1.0a21'` 启用 PDF 摄取。Redis、PostgreSQL 和 Temporal 服务需要单独部署或配置。

| 用途 | Extra |
| --- | --- |
| 文本 PDF 摄取 | `pdf` |
| Excel 工作簿摄取 | `xlsx` |
| 读取 Skill 文档 | `skills` |
| Tokenizer 协议计量 | `tokenizer` |
| Redis 客户端 | `redis` |
| PostgreSQL 客户端 | `postgres` |
| Temporal 客户端 | `temporal` |

完整 extras 见 [pyproject.toml](../pyproject.toml)。框架源码开发见[贡献指南](../CONTRIBUTING.md)。

## 排障

- 找不到 `relf` 时，激活安装 SDK 的虚拟环境，运行 `python -m pip show relf-agent` 检查安装路径。
- `pip check` 报告资料助手与 SDK 版本不匹配时，核对两者的版本，按上文安装同版本组合。
- 恢复已有 Run 时，继续使用运行时匹配的 SDK、配置与数据。见[恢复指南](recovery-guide.md)。
