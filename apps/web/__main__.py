"""Run the standalone relf-agent Web App on localhost."""

import argparse
import hashlib
import os
import re
import shutil
import sqlite3
import subprocess
from pathlib import Path

import uvicorn

from relf_agent.errors import RalfError

from . import records, storage
from .native import NativeRepository
from .publication import GitHubPublication
from .repository import RepositoryWorkflow
from .server import create_app


def main():
    parser = argparse.ArgumentParser(prog="python -m apps.web", description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--data-dir", type=Path)
    parser.add_argument("--backup-dir", type=Path, help="Automatic snapshot directory")
    maintenance = parser.add_mutually_exclusive_group()
    maintenance.add_argument(
        "--check-data", action="store_true", help="Check offline storage and exit"
    )
    maintenance.add_argument(
        "--backup-to", type=Path, help="Save an offline snapshot to a new directory"
    )
    maintenance.add_argument(
        "--restore-from", type=Path, help="Restore a snapshot to its original, absent directory"
    )
    maintenance.add_argument(
        "--import-record", type=Path, help="Import a read-only published task bundle and exit"
    )
    parser.add_argument(
        "--read-github",
        action="store_true",
        help="Use configured GitHub credentials for archived checks",
    )
    parser.add_argument("--model", help="OpenAI Responses model ID. Default: local demo.")
    parser.add_argument(
        "--native-repo", type=Path, help="Opt in to the original Codex repository workflow."
    )
    parser.add_argument("--native-test-image", help="Local Python test image ID (sha256:…).")
    parser.add_argument(
        "--repository",
        action="append",
        type=Path,
        default=[],
        help="Offer this Git checkout in the repository picker. Repeat for multiple repositories.",
    )
    parser.add_argument(
        "--native-test-exec-fixtures",
        action="store_true",
        help="Allow trusted repository tests to execute generated CLI fixtures in /fixtures.",
    )
    parser.add_argument("--worktree-root", type=Path, default=Path.home() / ".codex/worktrees")
    parser.add_argument("--docker-host", help="Docker Engine Unix endpoint for native Coding.")
    args = parser.parse_args()
    data_dir = args.data_dir or Path(".ralf/web-app") / ("openai" if args.model else "demo")
    data_dir = data_dir.resolve()
    key = hashlib.sha256(os.fsencode(data_dir)).hexdigest()[:16]
    backups = (args.backup_dir or Path(".ralf/web-backups")).resolve() / key
    if args.check_data or args.backup_to or args.restore_from or args.import_record:
        try:
            if args.import_record:
                sid = records.import_record(data_dir, args.import_record.resolve(), backups)
                print(f"Imported · ?chat={sid}")
                return
            if args.restore_from:
                storage.restore(data_dir, args.restore_from.resolve())
            with storage.exclusive(data_dir):
                count = storage.inspect_data(data_dir)
                if args.backup_to:
                    storage.backup(data_dir, args.backup_to.resolve())
            print(f"OK · {count} sessions · {data_dir}")
            return
        except (OSError, ValueError, sqlite3.Error, RalfError) as error:
            parser.error(str(error))
    if args.model and not os.environ.get("OPENAI_API_KEY"):
        parser.error("Set OPENAI_API_KEY before selecting an OpenAI model")
    native, repository = None, None
    if args.native_repo or args.repository:
        docker = shutil.which("docker")
        desktop = Path.home() / ".docker/run/docker.sock"
        host = (
            args.docker_host
            or os.environ.get("DOCKER_HOST")
            or (f"unix://{desktop}" if desktop.exists() else "unix:///var/run/docker.sock")
        )
        if (
            not args.model
            or not docker
            or not host.startswith("unix:///")
            or not re.fullmatch(r"sha256:[a-f0-9]{64}", args.native_test_image or "")
        ):
            parser.error(
                "Native Coding needs a real model, local Docker, and a pinned test image ID"
            )
        try:
            if args.native_repo:
                native = NativeRepository(args.native_repo, docker, host, args.native_test_image)
            if args.repository:
                repository = RepositoryWorkflow(
                    args.repository,
                    args.worktree_root,
                    docker,
                    host,
                    args.native_test_image,
                    executable_fixtures=args.native_test_exec_fixtures,
                )
        except (OSError, subprocess.SubprocessError) as error:
            parser.error(str(error))
    token = (
        os.environ.get("GH_TOKEN")
        or os.environ.get("GITHUB_TOKEN")
        or os.environ.get("GITHUB_PERSONAL_ACCESS_TOKEN")
    )
    uvicorn.run(
        create_app(
            data_dir,
            backups=backups,
            model=args.model,
            native_repository=native,
            repository_workflow=repository,
            github_publication=GitHubPublication(token)
            if token and (repository or args.read_github)
            else None,
        ),
        host="127.0.0.1",
        port=args.port,
        lifespan="on",
        proxy_headers=False,
        ws="none",
        timeout_graceful_shutdown=2,
    )


if __name__ == "__main__":
    main()
