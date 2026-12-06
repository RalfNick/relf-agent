---
title: Installation
description: Install the SDK from PyPI and the document assistant from GitHub Releases.
locale: en
slug: installation
sources: [docs/installation.md, docs/getting-started.md, docs/current-delivery.md, docs/releases/0.1.0a21.md, docs/document-ingestion.md]
---

## Requirements

Use **Python 3.11–3.13** and a virtual environment. The commands use Python 3.12. You can substitute `python3.11` or `python3.13`. The local SDK uses SQLite by default. The offline demo needs no model key, Redis, Temporal, or Docker.

## Install the SDK from PyPI

Create a virtual environment in an empty directory and install the SDK from [PyPI](https://pypi.org/project/relf-agent/0.1.0a21/).

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install relf-agent==0.1.0a21
python -m pip check
relf --version
```

Confirm that the CLI prints `Relf-Agent 0.1.0a21`. Import the SDK as `relf_agent` and use `relf` on the command line. Continue to the [quickstart](/en/docs/quickstart/) to run the offline ticket example.

## Install the document assistant from GitHub Releases

Install the SDK above, then install the matching document assistant wheel from the [GitHub Release](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a21) in the same virtual environment. The link includes the original wheel's SHA-256 digest.

```bash
python -m pip install 'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/relf_local_documents_example-0.1.0a21-py3-none-any.whl#sha256=1e1217800eaa1e412cf6ec0ba971945f04c9a5a95732e38e80684391ed691b85'
python -m pip check
relf-docs --help
```

Follow the [document assistant tutorial (Chinese)](repo:examples/local_documents/README.md) to set up the document directory and model.

## Add optional dependencies

Install extras in the active virtual environment as needed. For example, `python -m pip install 'relf-agent[pdf]==0.1.0a21'` enables PDF ingestion. Redis, PostgreSQL, and Temporal services need separate deployment or configuration.

| Purpose | Extra |
| --- | --- |
| Text PDF ingestion | `pdf` |
| Excel workbook ingestion | `xlsx` |
| Skill document parsing | `skills` |
| Tokenizer protocol accounting | `tokenizer` |
| Redis client | `redis` |
| PostgreSQL client | `postgres` |
| Temporal client | `temporal` |

See [pyproject.toml](repo:pyproject.toml) for the full list of extras and the [contributing guide](repo:CONTRIBUTING.md) for source development.

If `relf` cannot be found, activate the virtual environment where you installed the SDK, then run `python -m pip show relf-agent` to check its location.
