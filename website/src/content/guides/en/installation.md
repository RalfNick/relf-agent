---
title: Installation
description: Install the SDK from PyPI or pinned source, verify the version and add the document assistant or extras.
locale: en
slug: installation
sources: [docs/installation.md, docs/getting-started.md, docs/current-delivery.md, docs/releases/0.1.0a22.md, docs/document-ingestion.md]
---

## Requirements

Use **Python 3.11–3.13** and a virtual environment. The commands use Python 3.12. You can substitute `python3.11` or `python3.13`. The local SDK uses SQLite by default. The offline demo needs no model key, Redis, Temporal, or Docker.

## Install the SDK from PyPI

Create a virtual environment in an empty directory and install the SDK from [PyPI](https://pypi.org/project/relf-agent/0.1.0a22/).

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install relf-agent==0.1.0a22
python -m pip check
relf --version
```

Confirm that the CLI prints `Relf-Agent 0.1.0a22`. Import the SDK as `relf_agent` and use `relf` on the command line. Continue to the [quickstart](/en/docs/quickstart/) to run the offline ticket example.

## Install the document assistant from GitHub Releases

Install the SDK above, then install the matching document assistant wheel from the [GitHub Release](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a22) in the same virtual environment. The link includes the original wheel's SHA-256 digest.

```bash
python -m pip install 'https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a22/relf_local_documents_example-0.1.0a22-py3-none-any.whl#sha256=25e303e17bc89cf04ccc28ebcd7caf4b1952c67c16b672df395cfe78d9ff5e98'
python -m pip check
relf-docs --help
```

Follow the [document assistant tutorial (Chinese)](repo:examples/local_documents/README.md) to set up the document directory and model.

## Install the pinned source

The PyPI package is enough for the quickstart and application tutorial. To reproduce changes marked **Pinned source**, extract `examples/` scripts or run framework tests, open a new terminal and use Git and a separate environment in an empty directory.

```bash
git clone https://github.com/RalfNick/relf-agent.git
cd relf-agent
git checkout 79a1d7911b6f7ddca08f99794e688ef53ea04bc8
git rev-parse HEAD
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
python -m pip check
relf --version
```

`git rev-parse HEAD` should print the full commit above. This is the source commit for the [a22 release](repo:docs/releases/0.1.0a22.md). Expect `0.1.0a22` through `relf --version`. Record both values. Run the `git show` and `pytest` commands in later guides from this `relf-agent/` root.

For source extras use commands such as `python -m pip install -e '.[temporal]'`. To return to the PyPI tutorial, run `deactivate` and activate the original environment.

## Add optional dependencies

Install extras in the active virtual environment as needed. For example, `python -m pip install 'relf-agent[pdf]==0.1.0a22'` enables PDF ingestion. Redis, PostgreSQL, and Temporal services need separate deployment or configuration.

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
