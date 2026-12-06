---
title: 安装与环境
description: 安装公开 a21 SDK 与资料助手，或检出固定源码教程。
locale: zh
slug: installation
sources: [docs/installation.md, docs/getting-started.md, docs/project-naming.md, docs/current-delivery.md, docs/releases/0.1.0a21.md, docs/document-ingestion.md]
---

## 环境要求

a21 安装已验证 **Python 3.11–3.13**。本地教程使用 SQLite 和离线 Provider，无需模型密钥、Redis、Temporal 或 Docker。

Relf-Agent 处于 Alpha 阶段，API 和部署组合仍在演进。各组合的实际验证范围以仓库的[实现清单](repo:docs/implementation-status.md)为准。

## 从 GitHub 安装 a21

使用 Python 3.11–3.13，在空目录安装公开 SDK。

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install 'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/relf_agent-0.1.0a21-py3-none-any.whl#sha256=b460d984ac5e46822de023f11a5a4ebc2f102f892e86d9c1800ebb253d86141b'
python -m pip check
relf --version
```

版本应显示 `Relf-Agent 0.1.0a21`。若要运行资料助手，在该环境一并安装配套 wheel。

```bash
python -m pip install \
  'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/relf_agent-0.1.0a21-py3-none-any.whl#sha256=b460d984ac5e46822de023f11a5a4ebc2f102f892e86d9c1800ebb253d86141b' \
  'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/relf_local_documents_example-0.1.0a21-py3-none-any.whl#sha256=1e1217800eaa1e412cf6ec0ba971945f04c9a5a95732e38e80684391ed691b85'
python -m pip check
relf-docs --help
```

[GitHub Release](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a21)提供两份 wheel、两份 sdist 及其摘要。
[当前交付记录](current-delivery:docs/current-delivery.md)列出安装和验收范围。

## 固定源码教程

Relf-Agent 的固定源码基线为 **0.1.0a21**，仓库为 `RalfNick/relf-agent`。本指南统一使用发行名 `relf-agent`、Python 导入 `relf_agent` 和 CLI `relf`／`relf-*`。

```bash
git clone https://github.com/RalfNick/relf-agent.git
cd relf-agent
git checkout 05538b5faaf03c6a8a4be4e82c0bb33265e097fb
git rev-parse HEAD
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
relf --version
python -m pip check
```

两种安装方式均使用 SDK **0.1.0a21**。上面的 checkout 固定示例和技术链接所用的源码。`relf --version` 应显示 `Relf-Agent 0.1.0a21`。基础依赖含 `httpx` 和 `jsonschema`。恢复旧 Run 时保留原 SDK 和配置。

需要随包示例时，可从 [a21 Release](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a21) 下载源码归档。制品检查和平台覆盖见[当前交付记录](current-delivery:docs/current-delivery.md)。

如果已经获得本地 wheel，可以在虚拟环境中用 `python -m pip install /实际路径/包名.whl` 安装，并核对制品来源与版本。

## 先完成一个本地任务

安装完成后，进入[完整离线快速开始](/zh/docs/quickstart/)，在一页中完成创建项目、审批、恢复与结果检查。这个流程无需任何可选依赖或模型密钥。

## 按需要添加依赖

以下命令在源码仓库、已激活的虚拟环境中执行。安装客户端依赖不会创建外部服务。

| 用途 | 命令 |
| --- | --- |
| 开发与测试 | `python -m pip install -e '.[dev]'` |
| 读取 Skill 文档 | `python -m pip install -e '.[skills]'` |
| Tokenizer 协议计量 | `python -m pip install -e '.[tokenizer]'` |
| 文本 PDF 摄取 | `python -m pip install -e '.[pdf]'` |
| Excel 工作簿摄取 | `python -m pip install -e '.[xlsx]'` |
| Redis 客户端 | `python -m pip install -e '.[redis]'` |
| PostgreSQL 客户端 | `python -m pip install -e '.[postgres]'` |
| Temporal 客户端与相关依赖 | `python -m pip install -e '.[temporal]'` |

完整 extra 声明以 [pyproject.toml](repo:pyproject.toml) 为准。模型凭据通过进程环境配置，不写入代码或版本库。

## 确认安装

```bash
relf --help
relf --version
```

找不到 `relf` 时，先确认虚拟环境已经激活，再运行 `python -m pip show relf-agent` 检查安装位置。接下来阅读[快速开始](/zh/docs/quickstart/)，完成一次本地审批与跨进程恢复。
