"""The SDK source distribution carries its example and evaluation inputs."""

import ast
import os
import shutil
import subprocess
import sys
import tarfile
import tomllib
import zipfile
from email import message_from_bytes
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REQUIRED = (
    "pyproject.toml",
    "MANIFEST.in",
    "assistant.example.toml",
    "demo-documents/oncall.md",
    "demo-documents/reports.txt",
    "LICENSE",
    "NOTICE",
    "README.md",
)
EVALUATION_INPUTS = (
    "tools/evaluate_default_chains.py",
    "tools/release_gate.py",
    "evals/framework_matrix.py",
    "evals/guardrail_comparison/__main__.py",
    "evals/guardrail_comparison/requirements.txt",
    "evals/rag-cases.json",
    "evals/semantic_retrieval_comparison.py",
    "evals/semantic-retrieval-distractors.json",
    "evals/recovery_comparison/__main__.py",
    "evals/recovery_comparison/requirements.txt",
)


def test_sdk_sdist_contains_buildable_local_documents_example(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    for name in ("pyproject.toml", "MANIFEST.in", "README.md", "LICENSE", "NOTICE"):
        shutil.copy2(ROOT / name, source / name)
    shutil.copytree(ROOT / "src", source / "src", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(
        ROOT / "examples/local_documents",
        source / "examples/local_documents",
        ignore=shutil.ignore_patterns("__pycache__", "build", "*.egg-info"),
    )
    for name in EVALUATION_INPUTS:
        destination = source / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / name, destination)
    artifacts = tmp_path / "artifacts"
    env = {**os.environ, "PIP_NO_INDEX": "1", "PIP_DISABLE_PIP_VERSION_CHECK": "1"}
    env.pop("PYTHONPATH", None)
    built = subprocess.run(
        [sys.executable, "-m", "build", "--sdist", "--no-isolation", "--outdir", str(artifacts)],
        cwd=source,
        env=env,
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert built.returncode == 0, built.stdout + built.stderr
    (sdist,) = artifacts.glob("*.tar.gz")
    extracted = tmp_path / "extracted"
    with tarfile.open(sdist) as archive:
        names = archive.getnames()
        for name in REQUIRED:
            member = next(
                (n for n in names if n.endswith("/examples/local_documents/" + name)), None
            )
            assert member is not None, f"SDK sdist omits standalone application file: {name}"
            assert (
                archive.extractfile(member).read()
                == (ROOT / "examples/local_documents" / name).read_bytes()
            )
        for name in EVALUATION_INPUTS:
            member = next((n for n in names if n.endswith("/" + name)), None)
            assert member is not None, f"SDK sdist omits evaluation input: {name}"
            assert archive.extractfile(member).read() == (ROOT / name).read_bytes()
        archive.extractall(extracted, filter="data")
    (app,) = extracted.glob("*/examples/local_documents")
    app_artifacts = tmp_path / "app-artifacts"
    built = subprocess.run(
        [sys.executable, "-m", "build", "--no-isolation", "--outdir", str(app_artifacts)],
        cwd=app,
        env=env,
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert built.returncode == 0, built.stdout + built.stderr
    (app_sdist,) = app_artifacts.glob("*.tar.gz")
    with tarfile.open(app_sdist) as archive:
        files = {
            member.name.split("/", 1)[1]: member
            for member in archive.getmembers()
            if member.isfile()
        }
        for name in REQUIRED:
            assert name in files, f"Application sdist omits {name}"
            assert archive.extractfile(files[name]).read() == (app / name).read_bytes()
    (wheel,) = app_artifacts.glob("*.whl")
    sdk_version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    app_version = tomllib.loads((app / "pyproject.toml").read_text())["project"]["version"]
    with zipfile.ZipFile(wheel) as archive:
        assert "local_documents/cli.py" in archive.namelist()
        (metadata,) = (name for name in archive.namelist() if name.endswith("/METADATA"))
        package = message_from_bytes(archive.read(metadata))
        assert package["Name"] == "relf-local-documents-example"
        assert package["Version"] == app_version
        assert package.get_all("Requires-Dist") == [f"relf-agent=={sdk_version}"]
        module = ast.parse(archive.read("local_documents/__init__.py"))
        (version,) = (
            ast.literal_eval(node.value)
            for node in module.body
            if isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "__version__"
                for target in node.targets
            )
        )
        assert version == app_version
