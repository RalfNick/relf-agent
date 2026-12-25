"""Plan, approve and verify native repository tasks."""

import asyncio
import io
import json
import os
import tarfile
from contextlib import asynccontextmanager, closing, suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from relf_agent import (
    AgentSpec,
    DAGNode,
    DAGProposal,
    DynamicWorkflowSpec,
    GraphNode,
    GraphWorkflowSpec,
    InputMap,
    Literal,
    ModelResponse,
    NodeExecutorSpec,
    ToolCall,
    ValueRef,
)
from relf_agent.codex_connected_runner import ConnectedCodexCodingRunner
from relf_agent.codex_model_connection import CodexModelConnection
from relf_agent.delegated_coding import register_coding_tool
from relf_agent.errors import ValidationError
from relf_agent.runner_journal import RunnerJournal

from ._compat import preserve_executor_module
from .pytest_output import PytestFailures
from .worktree import PATCH, Repository, WorkspaceTasks, finish_file_operation, git

TOOL = "web-repository-coding"
ARTIFACTS = {
    PATCH: ("evidence", "diff", "text/x-diff"),
    "CHANGELOG.md": (None, "document", "text/markdown"),
    "tests.txt": ("evidence", "test_log", "text/plain"),
}


def failure_hints(log):
    """Extract a few test identifiers. Never copy raw output or parameter values."""
    failures = PytestFailures()
    for line in log.splitlines():
        failures.read_line(line)
        if failures.more_tests:
            break
    return failures.tests


class RepositoryAdapter:
    def __init__(self, tasks):
        self.tasks = tasks
        self.identity = tasks.identity

    async def stage(self, path, task):
        await self.tasks.stage(path, task)

    async def collect(self, path, task):
        return await self.tasks.collect_changes(path, task)


class RepositoryDispatch:
    identity = {"kind": "web-repository-dispatch", "version": "1"}

    async def complete(self, messages, tools):
        request = json.loads(messages[1]["content"])["request"]
        for message in messages:
            if message["role"] == "tool":
                receipt = json.loads(message["content"])
                artifacts = [item for item in receipt.get("artifacts", []) if item["path"] == PATCH]
                if (
                    len(artifacts) != 1
                    or receipt.get("native", {}).get("status") != "completed"
                    or not receipt.get("stop", {}).get("fenced")
                ):
                    raise ValidationError(
                        "The original Codex turn did not confirm its repository patch"
                    )
                return ModelResponse(
                    output={
                        "id": request["id"],
                        "artifact": artifacts[0],
                        "native": receipt["native"],
                    }
                )
        instruction = (
            "The preceding uncommitted edits are already staged in your workspace. "
            "Build on these edits, keeping them intact unless the request asks for changes. "
            if "previous" in request
            else ""
        )
        content = (
            f"Web workspace {request['id']}\n"
            "The repository source and tests are staged in /workspace. Work there with your native shell, "
            "read the relevant files and make a focused change for the request. Add regression coverage "
            "when useful. Work on the staged files directly. The host applies your edits to a dedicated Git "
            "worktree and runs the selected tests in a separate container. Do not install dependencies, use "
            "remote services, create a Git commit, or write a diff into the workspace. When the changes "
            "are on disk, give a short factual summary. "
            + instruction
            + "\n\nUser request:\n"
            + request["task"]
        )
        return ModelResponse(tool_calls=(ToolCall(TOOL, {"task": content}),))


class RepositoryPlanner:
    identity = {"kind": "web-repository-planner", "version": "1"}

    async def plan(self, request, caller):
        return DAGProposal(
            [
                DAGNode(
                    "coding",
                    "coding",
                    input=InputMap(
                        {
                            "assignment": Literal("在原生 Codex 容器中修复仓库。"),
                            "request": ValueRef(),
                        }
                    ),
                ),
                DAGNode(
                    "tests",
                    "tests",
                    depends_on=("coding",),
                    input=InputMap(
                        {
                            "assignment": Literal(
                                "应用改动到独立 worktree，并在隔离容器中执行选定的测试。"
                            ),
                            "change": ValueRef("coding"),
                        }
                    ),
                ),
                DAGNode(
                    "document",
                    "document",
                    depends_on=("tests",),
                    input=InputMap(
                        {
                            "assignment": Literal(
                                "根据实际 diff 与测试退出状态生成 Markdown 变更说明。"
                            ),
                            "evidence": ValueRef("tests"),
                            "request": ValueRef(),
                        }
                    ),
                ),
            ],
            output=InputMap({"evidence": ValueRef("tests"), "document": ValueRef("document")}),
        )


def repository_definition():
    return DynamicWorkflowSpec(
        "relf-web-repository",
        {
            "coding": AgentSpec(
                "web-repository-code",
                "Dispatch an approved original Codex repository task.",
                provider=TOOL,
                tools=(TOOL,),
                max_decisions=2,
            ),
            "tests": GraphWorkflowSpec(
                "web-repository-verify",
                [
                    GraphNode("apply", executor="web-repository-apply"),
                    GraphNode(
                        "test",
                        executor="web-repository-tests",
                        depends_on=("apply",),
                        input=ValueRef("apply"),
                    ),
                ],
                output=ValueRef("test"),
            ),
            "document": AgentSpec(
                "web-repository-document",
                "Write a short Markdown change note in the user's language based on the actual diff and test log. "
                "Report exactly which tests ran and whether they passed. With no diff, say that the worktree "
                "has no changes. Return Markdown without a surrounding code fence.",
                max_decisions=1,
            ),
        },
        planner="web-repository",
        plan_mode="dag",
        max_steps=3,
        max_revisions=1,
        max_concurrency=1,
        max_depth=3,
        child_budget=6,
    )


@preserve_executor_module
class ApplyRepositoryChange:
    def __init__(self, tasks):
        self.tasks = tasks
        self.identity = {"kind": "web-repository-apply", "workspace": tasks.identity}

    async def execute(self, input, config, context):
        change = input["change"]
        result = self.tasks.checked_patch(change["id"], change["artifact"])
        await finish_file_operation(self.tasks.apply, change["id"], result["diff"])
        return {"id": change["id"], "native": change["native"], **result}


@preserve_executor_module
class RunRepositoryTests:
    def __init__(self, tasks, docker, host, image, *, executable_fixtures=False):
        self.executable_fixtures = executable_fixtures
        self.tasks, self.docker, self.host, self.image = tasks, docker, host, image
        self.identity = {
            "kind": "web-repository-tests",
            "workspace": tasks.identity,
            "image": image,
            "docker": docker,
            "host": host,
        }
        if executable_fixtures:
            self.identity["executable_fixtures"] = True

    async def docker_process(self, *arguments):
        return await asyncio.create_subprocess_exec(
            self.docker,
            "--host",
            self.host,
            *arguments,
            env={"PATH": os.defpath},
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )

    async def execute(self, input, config, context):
        job_id = input["id"]
        request = self.tasks.load(job_id)
        directory = self.tasks.directory(job_id)
        candidate = (directory / "candidate").read_text()
        archive = await asyncio.to_thread(
            git, f"--git-dir={directory / 'compare.git'}", "archive", candidate
        )
        with TemporaryDirectory(prefix="relf-web-test-") as temporary:
            stage = extract_test_workspace(archive.stdout, temporary)
            exit_code, output = await self.run(stage, request["test_command"])
        return {
            "diff": input["diff"],
            "worktree": input["worktree"],
            "native": input["native"],
            "test_exit": exit_code,
            "test_command": request["test_command"],
            "test_log": f"$ {request['test_command']}\n{output}\nExit status: {exit_code}\n",
        }

    async def run(self, stage, command):
        name = f"relf-web-repo-test-{uuid4().hex}"
        fixture_mount = (
            ("--tmpfs", "/fixtures:rw,exec,nosuid,nodev,size=64m,mode=1777")
            if self.executable_fixtures
            else ()
        )
        process = await self.docker_process(
            "run",
            "--rm",
            "--name",
            name,
            "--pull=never",
            "--network=none",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--memory=1g",
            "--pids-limit=128",
            "--user=65534:65534",
            "--tmpfs",
            "/tmp:rw,nosuid,nodev,size=128m",
            "--tmpfs",
            "/repo:rw,nosuid,nodev,size=256m,mode=1777",
            *fixture_mount,
            "--mount",
            f"type=bind,src={stage},dst=/source,readonly",
            "--workdir=/repo",
            "--env=PYTHONPATH=/repo/src",
            "--env=PYTHONDONTWRITEBYTECODE=1",
            "--env=HOME=/tmp",
            self.image,
            "sh",
            "-c",
            'cp -R /source/. /repo/ && exec sh -c "$1"',
            "relf-tests",
            command,
        )
        output = bytearray()
        truncated = False
        try:
            async with asyncio.timeout(120):
                while chunk := await process.stdout.read(4096):
                    output.extend(chunk)
                    if len(output) > 24000:
                        truncated = True
                        del output[:-24000]
                exit_code = await process.wait()
        except TimeoutError:
            exit_code = 124
            output.extend(b"\nTest deadline reached.\n")
        finally:
            if process.returncode is None:
                with suppress(ProcessLookupError):
                    process.kill()
                await process.wait()
                removal = await self.docker_process("rm", "-f", name)
                await removal.communicate()
        return exit_code, ("[Earlier output truncated]\n" if truncated else "") + output.decode(
            errors="replace"
        )


def extract_test_workspace(data, temporary):
    stage = Path(temporary).resolve()
    with tarfile.open(fileobj=io.BytesIO(data)) as archive:
        archive.extractall(stage, filter="data")
    stage.chmod(0o755)
    return stage


class RepositoryWorkflow:
    def __init__(self, paths, worktrees, docker, host, image, *, executable_fixtures=False):
        self.executable_fixtures = executable_fixtures
        self.repos = [Repository(path) for path in paths]
        self.worktrees, self.docker, self.host, self.image = worktrees, docker, host, image

    @asynccontextmanager
    async def register(self, directory, model, tools, executors):
        self.tasks = WorkspaceTasks(directory / "repository-tasks", self.worktrees, self.repos)
        root = directory.resolve() / "repository-native"
        root.mkdir(mode=0o700, exist_ok=True)
        connection = CodexModelConnection(
            "https://api.openai.com/v1", model, "OPENAI_API_KEY", "web-openai-project", "1"
        )
        with closing(
            RunnerJournal(str(directory / "repository-native.sqlite"), identity=connection.identity)
        ) as journal:
            runner = ConnectedCodexCodingRunner(
                root,
                connection=connection,
                journal=journal,
                docker_executable=self.docker,
                docker_host=self.host,
                request_timeout=60,
                run_timeout=240,
                workspace=RepositoryAdapter(self.tasks),
            )
            try:
                register_coding_tool(
                    tools,
                    runner,
                    name=TOOL,
                    description="Run native Codex in an approved project worktree.",
                )
                executors.register(
                    NodeExecutorSpec(
                        "web-repository-apply",
                        "Apply the native workspace diff",
                        effect="idempotent_write",
                    ),
                    ApplyRepositoryChange(self.tasks),
                )
                executors.register(
                    NodeExecutorSpec(
                        "web-repository-tests",
                        "Run the chosen tests in isolation",
                        effect="read_only",
                    ),
                    RunRepositoryTests(
                        self.tasks,
                        self.docker,
                        self.host,
                        self.image,
                        executable_fixtures=self.executable_fixtures,
                    ),
                )
                yield RepositoryDispatch()
            finally:
                await runner.aclose()
