---
title: 安装与环境
description: 从正式 PyPI 安装 SDK，从 GitHub Release 安装资料助手。
locale: zh
slug: installation
sources: [docs/installation.md, docs/getting-started.md, docs/current-delivery.md, docs/releases/0.1.0a21.md, docs/document-ingestion.md]
---

## 环境要求

使用 **Python 3.11–3.13** 和独立虚拟环境。命令以 Python 3.12 为例，可换成 `python3.11` 或 `python3.13`。默认本地 SDK 使用 SQLite，离线示例无需模型密钥、Redis、Temporal 或 Docker。

## 从 PyPI 安装 SDK

在空目录中创建虚拟环境，从[正式 PyPI](https://pypi.org/project/relf-agent/0.1.0a21/)安装 SDK。

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install relf-agent==0.1.0a21
python -m pip check
relf --version
```

确认 CLI 显示 `Relf-Agent 0.1.0a21`。Python 导入名为 `relf_agent`，命令行入口为 `relf`。安装完成后，进入[快速开始](/zh/docs/quickstart/)运行离线工单。

## 从 GitHub Release 安装资料助手

先按上面的命令安装 SDK，再在同一虚拟环境中安装 [GitHub Release](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a21) 提供的配套资料助手 wheel。链接中的 SHA-256 用于核对原包。

```bash
python -m pip install 'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/relf_local_documents_example-0.1.0a21-py3-none-any.whl#sha256=1e1217800eaa1e412cf6ec0ba971945f04c9a5a95732e38e80684391ed691b85'
python -m pip check
relf-docs --help
```

接着按[资料助手教程](repo:examples/local_documents/README.md)准备扫描目录和模型配置。

## 添加可选依赖

在已激活的虚拟环境中按需安装 extras。例如，`python -m pip install 'relf-agent[pdf]==0.1.0a21'` 启用 PDF 摄取。Redis、PostgreSQL 和 Temporal 服务需要单独部署或配置。

| 用途 | Extra |
| --- | --- |
| 文本 PDF 摄取 | `pdf` |
| Excel 工作簿摄取 | `xlsx` |
| 读取 Skill 文档 | `skills` |
| Tokenizer 协议计量 | `tokenizer` |
| Redis 客户端 | `redis` |
| PostgreSQL 客户端 | `postgres` |
| Temporal 客户端 | `temporal` |

完整 extras 见 [pyproject.toml](repo:pyproject.toml)。框架源码开发见[贡献指南](repo:CONTRIBUTING.md)。

找不到 `relf` 时，确认已激活安装 SDK 的虚拟环境，再用 `python -m pip show relf-agent` 检查安装位置。
