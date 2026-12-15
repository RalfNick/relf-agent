---
title: 安装与环境
description: 选择 PyPI 或固定源码安装 SDK，核对版本，再按需添加资料助手和扩展。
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

## 安装固定源码

只跑快速开始和连续应用教程，用上面的 PyPI 包即可。要复现标有**固定源码**的修复、提取 `examples/` 脚本或运行框架测试，请另开终端，在空目录里使用 Git 和独立虚拟环境。

```bash
git clone https://github.com/RalfNick/relf-agent.git
cd relf-agent
git checkout 074b4ade19dc907d5b108e0c8e872b4e50fdc71d
git rev-parse HEAD
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
python -m pip check
relf --version
```

`git rev-parse HEAD` 应输出上方完整提交号。此提交晚于 [a21 发布](repo:docs/releases/0.1.0a21.md)，但 `relf --version` 仍显示 `0.1.0a21`。请同时记录提交号和版本号。后文的 `git show` 和 `pytest` 命令都从这里的 `relf-agent/` 根目录执行。

源码环境按需使用 `python -m pip install -e '.[temporal]'` 等命令添加依赖。回到 PyPI 教程时，先用 `deactivate` 退出，再激活原来的虚拟环境。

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
