"""Opt-in native Codex workflow for a bounded fix in a relf-agent checkout."""

import ast
import asyncio
import difflib
import hashlib
import io
import json
import os
import re
import subprocess
import tarfile
import textwrap
from contextlib import asynccontextmanager, closing, suppress
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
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

SOURCE = "src/relf_agent/chunking.py"
TEST = "tests/test_document_ingestion.py"
CANDIDATE = "paragraph_split.py"
TOOL = "web-native-coding"
ARTIFACTS = {
    "chunking.patch": ("evidence", "diff", "text/x-diff"),
    "CHANGELOG.md": (None, "document", "text/markdown"),
    "tests.txt": ("evidence", "test_log", "text/plain"),
}
REGRESSION = """\
import pytest

from relf_agent.chunking import ParagraphChunker
from relf_agent.document_parsing import TextDocumentParser
from relf_agent.ingestion_types import SourceDocument


@pytest.mark.parametrize("separator", [b"\\n\\n", b"\\r\\n\\r\\n", b"\\r\\r", b"\\r \\r\\n"])
def test_paragraph_separator(separator):
    source = b"abc" + separator + b"defghij"
    parsed = TextDocumentParser().parse(SourceDocument("source", source))
    spans = ParagraphChunker(size=8).split(parsed)
    boundary = 3 + len(separator)
    assert [(span.start, span.end) for span in spans] == [(0, boundary), (boundary, len(source))]


@pytest.mark.parametrize("line_ending", [b"\\n", b"\\r\\n", b"\\r"])
def test_single_line_ending_is_not_a_paragraph_separator(line_ending):
    source = b"abc" + line_ending + b"defghij"
    parsed = TextDocumentParser().parse(SourceDocument("source", source))
    spans = ParagraphChunker(size=8).split(parsed)
    assert [(span.start, span.end) for span in spans] == [(0, 8), (8, len(source))]
"""


class NativePlanner:
    identity = {"kind": "relf-web-native-planner", "version": "1"}

    async def plan(self, request, caller):
        return DAGProposal(
            [
                DAGNode(
                    "coding",
                    "coding",
                    input=InputMap(
                        {"assignment": Literal("在原生 Codex 容器中修复段落换行识别。")}
                    ),
                ),
                DAGNode(
                    "tests",
                    "tests",
                    depends_on=("coding",),
                    input=InputMap(
                        {
                            "assignment": Literal(
                                "在隔离的 Docker 容器里跑修复前后的仓库测试，通过后应用修复。"
                            ),
                            "candidate": ValueRef("coding"),
                        }
                    ),
                ),
                DAGNode(
                    "document",
                    "document",
                    depends_on=("tests",),
                    input=InputMap(
                        {
                            "assignment": Literal("根据真实仓库的补丁和测试结果编写变更说明。"),
                            "evidence": ValueRef("tests"),
                            "task": ValueRef(),
                        }
                    ),
                ),
            ],
            output=InputMap({"evidence": ValueRef("tests"), "document": ValueRef("document")}),
        )


def native_definition():
    return DynamicWorkflowSpec(
        "relf-web-native-repo",
        {
            "coding": AgentSpec(
                "web-native-code",
                "Dispatch the approved repository fix to native Codex.",
                provider=TOOL,
                tools=(TOOL,),
                max_decisions=2,
            ),
            "tests": GraphWorkflowSpec(
                "web-native-verification",
                [
                    GraphNode("verify", executor="web-native-tests"),
                    GraphNode(
                        "apply",
                        executor="web-native-apply",
                        depends_on=("verify",),
                        input=ValueRef("verify"),
                    ),
                ],
                output=ValueRef("apply"),
            ),
            "document": AgentSpec(
                "web-native-document",
                "Write a compact Markdown change note in the user's language. Describe the bug, "
                "the source change, and the actual regression tests. Use the supplied patch and test "
                "evidence only. Return the Markdown itself without an enclosing code fence.",
                max_decisions=1,
            ),
        },
        planner="web-native",
        plan_mode="dag",
        max_steps=3,
        max_revisions=1,
        max_concurrency=1,
        max_depth=3,
        child_budget=6,
    )


def paragraph_method(source):
    for node in ast.parse(source).body:
        if isinstance(node, ast.ClassDef) and node.name == "ParagraphChunker":
            for method in node.body:
                if isinstance(method, ast.FunctionDef) and method.name == "split":
                    return method.lineno - 1, method.end_lineno
    raise ValidationError("The checkout does not contain ParagraphChunker.split")


def replace_method(original, artifact):
    candidate = textwrap.dedent(artifact.decode()).strip("\n") + "\n"
    statements = ast.parse(candidate).body
    if (
        len(statements) != 1
        or not isinstance(statements[0], ast.FunctionDef)
        or statements[0].name != "split"
        or statements[0].decorator_list
    ):
        raise ValidationError("Native Coding must return one undecorated split method")
    start, end = paragraph_method(original)
    lines = original.decode().splitlines(keepends=True)
    lines[start:end] = [textwrap.indent(candidate, "    ")]
    return "".join(lines).encode()


class NativeDispatch:
    def __init__(self, original):
        start, end = paragraph_method(original)
        source = textwrap.dedent("".join(original.splitlines(keepends=True)[start:end]))
        self.task = (
            f"Fix ParagraphChunker.split in the relf-agent file {SOURCE}. Recognize blank lines "
            "using LF, CRLF or standalone CR, including mixed endings and spaces or tabs on "
            "the blank line. A single CRLF is one newline. Preserve original offsets and chunk "
            "limits. The host will splice your method and run repository tests. Use your native "
            f"shell and a single cat heredoc to write /workspace/{CANDIDATE}. Write only the new "
            "split function at column zero, without imports, as the original imports remain "
            f"available. After the file is written, reply done.\n\n{source}"
        )
        self.identity = {
            "kind": "relf-web-native-dispatch",
            "version": "1",
            "task_sha256": hashlib.sha256(self.task.encode()).hexdigest(),
        }

    async def complete(self, messages, tools):
        for message in messages:
            if message["role"] == "tool":
                receipt = json.loads(message["content"])
                candidate_metadata(receipt)
                return ModelResponse(output=receipt)
        return ModelResponse(tool_calls=(ToolCall(TOOL, {"task": self.task}),))


class NativeRepository:
    def __init__(self, repo, docker, host, test_image):
        self.path = Path(repo).resolve(strict=True)
        self.docker = str(Path(docker).absolute())
        self.host = host
        self.test_image = test_image
        if self.git("rev-parse", "--show-toplevel").decode().strip() != str(self.path):
            raise ValidationError("Native Coding requires the root of a relf-agent Git checkout")
        self.revision = self.git("rev-parse", "HEAD").decode().strip()
        self.original = self.git("show", f"{self.revision}:{SOURCE}")

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.path), *args], timeout=15)

    def apply(self, candidate):
        target = self.path / SOURCE
        if self.git("rev-parse", "HEAD").decode().strip() != self.revision or target.is_symlink():
            raise ValidationError("The original repository checkout changed")
        current = target.read_bytes()
        if current == candidate:
            return
        if current != self.original:
            raise ValidationError("The target has different edits in the repository")
        with NamedTemporaryFile(dir=target.parent, delete=False) as temp:
            temp.write(candidate)
        try:
            Path(temp.name).chmod(target.stat().st_mode & 0o777)
            os.replace(temp.name, target)
        finally:
            Path(temp.name).unlink(missing_ok=True)

    @asynccontextmanager
    async def register(self, directory, model, tools, executors):
        root = directory.resolve() / "native-coding"
        root.mkdir(mode=0o700, exist_ok=True)
        connection = CodexModelConnection(
            "https://api.openai.com/v1", model, "OPENAI_API_KEY", "web-openai-project", "1"
        )
        with closing(
            RunnerJournal(str(directory / "native.sqlite"), identity=connection.identity)
        ) as journal:
            runner = ConnectedCodexCodingRunner(
                root,
                connection=connection,
                journal=journal,
                docker_executable=self.docker,
                docker_host=self.host,
                request_timeout=60,
                run_timeout=180,
            )
            try:
                register_coding_tool(tools, runner, name=TOOL)
                executors.register(
                    NodeExecutorSpec(
                        "web-native-tests",
                        "Verify the candidate in the test container",
                        effect="read_only",
                    ),
                    VerifyRepository(self, root),
                )
                executors.register(
                    NodeExecutorSpec(
                        "web-native-apply", "Apply the verified change", effect="idempotent_write"
                    ),
                    ApplyRepository(self),
                )
                yield NativeDispatch(self.original.decode())
            finally:
                await runner.aclose()


def candidate_metadata(receipt):
    if (
        not receipt.get("stop", {}).get("fenced")
        or receipt.get("native", {}).get("status") != "completed"
    ):
        raise ValidationError("Expected a completed and stopped native Coding turn")
    matches = [item for item in receipt["artifacts"] if item["path"] == CANDIDATE]
    if len(matches) != 1:
        raise ValidationError(f"Native Coding must produce {CANDIDATE}")
    return matches[0]


def read_candidate(root, receipt):
    artifact = candidate_metadata(receipt)
    stop = receipt["stop"]
    for folder in root.iterdir():
        metadata = folder / "environment.json"
        if folder.is_symlink() or not metadata.is_file():
            continue
        environment = json.loads(metadata.read_text())
        if (environment["container_id"], environment["generation"]) != (
            stop["container_id"],
            stop["generation"],
        ):
            continue
        path = folder / "workspace" / CANDIDATE
        if path.parent.is_symlink():
            break
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as handle:
            candidate = handle.read(8193)
        if (
            len(candidate) == artifact["size"] <= 8192
            and hashlib.sha256(candidate).hexdigest() == artifact["sha256"]
        ):
            return candidate
        break
    raise ValidationError("Native Coding artifact bytes do not match the receipt")


def stage_repository(archive, temporary):
    stage = Path(temporary).resolve()
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:") as snapshot:
        snapshot.extractall(stage, filter="data")
    stage.chmod(0o755)
    (stage / "test_paragraph_regression.py").write_text(REGRESSION, encoding="utf-8")
    return stage


@preserve_executor_module
class VerifyRepository:
    def __init__(self, repo, root):
        self.repo, self.root = repo, root
        self.identity = {
            "kind": "relf-web-native-verification",
            "version": "1",
            "repo": str(repo.path),
            "revision": repo.revision,
            "image": repo.test_image,
        }

    async def docker(self, args):
        return await asyncio.create_subprocess_exec(
            self.repo.docker,
            "--host",
            self.repo.host,
            *args,
            env={"PATH": "/usr/bin:/bin"},
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )

    async def tests(self, stage):
        name = "relf-web-tests-" + uuid4().hex
        process = await self.docker(
            [
                "run",
                "--rm",
                "--name",
                name,
                "--pull=never",
                "--network=none",
                "--read-only",
                "--cap-drop=ALL",
                "--security-opt=no-new-privileges",
                "--memory=512m",
                "--pids-limit=64",
                "--user=65534:65534",
                "--tmpfs",
                "/tmp:rw,nosuid,nodev,noexec,size=64m",
                "--mount",
                f"type=bind,src={stage},dst=/repo,readonly",
                "--workdir=/repo",
                "--env=PYTHONPATH=/repo/src",
                self.repo.test_image,
                "python",
                "-B",
                "-m",
                "pytest",
                "-q",
                "-p",
                "no:cacheprovider",
                TEST,
                "test_paragraph_regression.py",
            ]
        )
        try:
            output, _ = await asyncio.wait_for(process.communicate(), timeout=45)
        finally:
            if process.returncode is None:
                with suppress(ProcessLookupError):
                    process.kill()
                await process.wait()
                removal = await self.docker(["rm", "-f", name])
                await removal.communicate()
        return process.returncode, output.decode(errors="replace")

    async def execute(self, input, config, context):
        candidate = replace_method(
            self.repo.original, read_candidate(self.root, input["candidate"])
        )
        archive = await asyncio.to_thread(self.repo.git, "archive", self.repo.revision, "src", TEST)
        with TemporaryDirectory(prefix="relf-web-repo-") as temporary:
            stage = stage_repository(archive, temporary)
            before_status, before = await self.tests(stage)
            (stage / SOURCE).write_bytes(candidate)
            after_status, after = await self.tests(stage)
        passed = re.search(r"(\d+) passed", after)
        if (
            before_status != 1
            or "test_paragraph_separator" not in before
            or after_status != 0
            or not passed
        ):
            raise ValidationError(
                "Repository tests must reproduce the paragraph bug and pass with the patch"
            )
        original = self.repo.original
        return {
            "file": candidate.decode(),
            "diff": "".join(
                difflib.unified_diff(
                    original.decode().splitlines(keepends=True),
                    candidate.decode().splitlines(keepends=True),
                    fromfile=f"a/{SOURCE}",
                    tofile=f"b/{SOURCE}",
                )
            ),
            "test_log": f"Commit {self.repo.revision}\n\nBefore patch\n{before}\nAfter patch\n{after}",
            "baseline_failed": True,
            "passed": int(passed[1]),
            "native": input["candidate"]["native"],
        }


@preserve_executor_module
class ApplyRepository:
    def __init__(self, repo):
        self.repo = repo
        self.identity = {
            "kind": "relf-web-native-apply",
            "version": "1",
            "repo": str(repo.path),
            "revision": repo.revision,
        }

    async def execute(self, input, config, context):
        self.repo.apply(input["file"].encode())
        return {key: value for key, value in input.items() if key != "file"}
