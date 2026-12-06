---
title: Installation
description: Install the public a21 SDK and document assistant, or use the pinned source tutorial.
locale: en
slug: installation
sources: [docs/installation.md, docs/getting-started.md, docs/project-naming.md, docs/current-delivery.md, docs/releases/0.1.0a21.md, docs/document-ingestion.md]
---

## Requirements

Use **Python 3.11–3.13** for the verified a21 install paths. The local introduction uses SQLite and an offline provider. It needs no model key, Redis, Temporal or Docker.

Relf-Agent is in Alpha. APIs and deployment combinations continue to evolve. See the repository's [implementation status (Chinese)](repo:docs/implementation-status.md) for the actual verification scope of each combination.

## Install a21 from GitHub

Use Python 3.11–3.13 and install the public SDK from an empty directory.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install 'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/relf_agent-0.1.0a21-py3-none-any.whl#sha256=b460d984ac5e46822de023f11a5a4ebc2f102f892e86d9c1800ebb253d86141b'
python -m pip check
relf --version
```

The CLI should report `Relf-Agent 0.1.0a21`. For the document assistant, install the matching wheel in that environment.

```bash
python -m pip install \
  'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/relf_agent-0.1.0a21-py3-none-any.whl#sha256=b460d984ac5e46822de023f11a5a4ebc2f102f892e86d9c1800ebb253d86141b' \
  'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/relf_local_documents_example-0.1.0a21-py3-none-any.whl#sha256=1e1217800eaa1e412cf6ec0ba971945f04c9a5a95732e38e80684391ed691b85'
python -m pip check
relf-docs --help
```

The [GitHub Release](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a21) lists both wheels, both source archives, and their SHA-256 digests.
See the [current delivery record (Chinese)](current-delivery:docs/current-delivery.md) for the verification scope.

## Pinned source tutorial

The source tutorial pins the **0.1.0a21** source of Relf-Agent at `RalfNick/relf-agent`. Its distribution, Python import and CLI names are `relf-agent`, `relf_agent`, and `relf` / `relf-*`.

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

Both installation paths use SDK **0.1.0a21**. The checkout above fixes the source used for examples and technical links. `relf --version` should show `Relf-Agent 0.1.0a21`. The base dependencies include `httpx` and `jsonschema`. Keep the original SDK and configuration for old Runs.

Download source archives from the [a21 release](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a21) when you need the packaged examples. The [current delivery record](current-delivery:docs/current-delivery.md) lists artifact checks and platform coverage.

If you have a local wheel, install it in a virtual environment with `python -m pip install /actual/path/package.whl`. Verify its source and version.

## Complete a local task first

Continue to the [complete offline quickstart](/en/docs/quickstart/). Create a project, approve, resume and inspect the result on one page. This flow needs no optional dependencies or model credentials.

## Add optional dependencies

Run these commands from the source checkout with the virtual environment active. Installing clients does not provision external services.

| Purpose | Command |
| --- | --- |
| Development and tests | `python -m pip install -e '.[dev]'` |
| Skill document parsing | `python -m pip install -e '.[skills]'` |
| Tokenizer protocol accounting | `python -m pip install -e '.[tokenizer]'` |
| Text PDF ingestion | `python -m pip install -e '.[pdf]'` |
| Excel workbook ingestion | `python -m pip install -e '.[xlsx]'` |
| Redis client | `python -m pip install -e '.[redis]'` |
| PostgreSQL client | `python -m pip install -e '.[postgres]'` |
| Temporal client and related dependencies | `python -m pip install -e '.[temporal]'` |

The complete extras are declared in [pyproject.toml](repo:pyproject.toml). Supply model credentials through the process environment, outside source control.

## Verify the installation

```bash
relf --help
relf --version
```

If `relf` cannot be found, activate the virtual environment and inspect `python -m pip show relf-agent`. Continue to the [quickstart](/en/docs/quickstart/) for local approval and cross-process recovery.
