"""Alpha 22 publication accepts only the original qualified SDK archives."""

import hashlib
import importlib
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def release(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "tools"))
    return importlib.import_module("check_sdk_publication")


@pytest.fixture
def evidence(release):
    names = (*release.SDK_FILES, "relf_local_documents_example-0.1.0a22.tar.gz")
    blobs = {name: f"frozen archive {name}".encode() for name in names}
    manifest = {
        "version": release.VERSION,
        "distribution_name": "relf-agent",
        "artifacts": {name: hashlib.sha256(blob).hexdigest() for name, blob in blobs.items()},
    }
    return (
        manifest,
        blobs,
        {
            release.RUN_PATH: {
                "id": release.RUN_ID,
                "run_attempt": 1,
                "workflow_id": 387205463,
                "path": ".github/workflows/ci.yml",
                "head_sha": release.RELEASE_SHA,
                "event": "workflow_dispatch",
                "status": "completed",
                "conclusion": "success",
                "repository": {"id": release.REPOSITORY_ID, "full_name": release.REPOSITORY},
                "head_repository": {"id": release.REPOSITORY_ID, "full_name": release.REPOSITORY},
            },
            release.JOBS_PATH: {
                "total_count": len(release.REQUIRED_JOBS),
                "jobs": [
                    {
                        "name": name,
                        "status": "completed",
                        "conclusion": "success",
                        "run_id": release.RUN_ID,
                        "run_attempt": 1,
                        "head_sha": release.RELEASE_SHA,
                    }
                    for name in sorted(release.REQUIRED_JOBS)
                ],
            },
            release.TAG_PATH: {"object": {"sha": release.RELEASE_SHA, "type": "commit"}},
            release.RELEASE_PATH: {
                "id": 482935610,
                "tag_name": "v0.1.0a22",
                "target_commitish": release.RELEASE_SHA,
                "draft": False,
                "prerelease": True,
                "published_at": "2026-12-05T13:01:36Z",
                "assets": [
                    {
                        "name": name,
                        "browser_download_url": release.DOWNLOAD_PREFIX + name,
                        "digest": "sha256:" + manifest["artifacts"][name],
                        "state": "uploaded",
                        "size": len(blob),
                    }
                    for name, blob in blobs.items()
                ],
            },
        },
    )


def test_prepares_only_original_sdk_bytes(release, evidence, tmp_path):
    manifest, blobs, api = evidence
    output = tmp_path / "handoff"
    seen = []

    def download(url, size):
        name = url.removeprefix(release.DOWNLOAD_PREFIX)
        seen.append(name)
        assert size == len(blobs[name])
        return blobs[name]

    result = release.prepare(manifest, api.__getitem__, download, output)

    assert set(seen) == set(release.SDK_FILES)
    assert {p.name: p.read_bytes() for p in output.iterdir()} == {
        name: blobs[name] for name in release.SDK_FILES
    }
    assert result == {name: manifest["artifacts"][name] for name in release.SDK_FILES}


@pytest.mark.parametrize(
    "section,field,bad",
    [
        ("RUN_PATH", "head_sha", "changed"),
        ("RUN_PATH", "run_attempt", 2),
        ("RUN_PATH", "path", ".github/workflows/alpha8-release-gate.yml"),
        ("RUN_PATH", "conclusion", "failure"),
        ("JOBS_PATH", "jobs", []),
        ("TAG_PATH", "object", {"sha": "moved", "type": "commit"}),
        ("RELEASE_PATH", "draft", True),
        ("RELEASE_PATH", "id", 470326047),
        ("RUN_PATH", "id", 47515321691),
        ("RELEASE_PATH", "target_commitish", "changed"),
    ],
)
def test_bad_release_or_ci_evidence_prevents_download(
    release, evidence, tmp_path, section, field, bad
):
    manifest, _, api = evidence
    api[getattr(release, section)][field] = bad
    output = tmp_path / "handoff"

    def unexpected(*_):
        pytest.fail("unqualified release attempted to download")

    with pytest.raises(RuntimeError):
        release.prepare(manifest, api.__getitem__, unexpected, output)
    assert not output.exists()


@pytest.mark.parametrize("mismatch", ["attempt", "failed_job", "foreign_asset", "damaged_bytes"])
def test_rejects_mixed_attempts_and_changed_assets(release, evidence, tmp_path, mismatch):
    manifest, blobs, api = evidence
    if mismatch == "attempt":
        api[release.JOBS_PATH]["jobs"][0]["run_attempt"] = 2
    elif mismatch == "failed_job":
        api[release.JOBS_PATH]["jobs"][0]["conclusion"] = "failure"
    elif mismatch == "foreign_asset":
        asset = api[release.RELEASE_PATH]["assets"][0]
        asset["browser_download_url"] = "https://example.org/" + asset["name"]
    else:
        blobs[release.SDK_FILES[0]] = b"damaged"
    output = tmp_path / "handoff"

    with pytest.raises(RuntimeError):
        release.prepare(
            manifest,
            api.__getitem__,
            lambda url, _: blobs[url.removeprefix(release.DOWNLOAD_PREFIX)],
            output,
        )
    assert not output.exists()


def test_public_install_commands_use_pypi_sdk_and_frozen_example_wheel():
    from relf_agent import __version__

    manifest = json.loads((ROOT / "tools/unified_candidate_artifacts.json").read_text())
    version = manifest["version"]
    assert version == __version__
    example = next(
        name
        for name in manifest["artifacts"]
        if name.startswith("relf_local_documents_example-") and name.endswith(".whl")
    )
    pypi_command = f"python -m pip install relf-agent=={version}"
    pypi_page = f"https://pypi.org/project/relf-agent/{version}/"
    release_page = f"https://github.com/RalfNick/relf-agent/releases/tag/v{version}"
    prefix = f"https://github.com/RalfNick/relf-agent/releases/download/v{version}/"
    example_url = prefix + example + "#sha256=" + manifest["artifacts"][example]

    def check_sdk(path):
        content = (ROOT / path).read_text()
        install_commands = [
            line for line in content.splitlines() if line.startswith("python -m pip install ")
        ]
        assert install_commands and install_commands[0] == pypi_command, path
        return content

    for path in ("README.md", "README.en.md", "docs/getting-started.md"):
        check_sdk(path)
    for path in ("docs/installation.md", "docs/current-delivery.md"):
        content = check_sdk(path)
        assert example_url in content and pypi_page in content and release_page in content

    for locale in ("zh", "en"):
        directory = f"website/src/content/guides/{locale}"
        install = check_sdk(f"{directory}/installation.md")
        quickstart = check_sdk(f"{directory}/quickstart.md")
        assert example_url in install and pypi_page in install and release_page in install
        assert f"/{locale}/docs/installation/" in quickstart


def test_workflow_is_manual_and_verify_has_no_upload_permission():
    yaml = pytest.importorskip("yaml")
    workflow = yaml.safe_load((ROOT / ".github/workflows/alpha21-pypi-publish.yml").read_text())
    assert set(workflow["on"]) == {"workflow_dispatch"}
    target = workflow["on"]["workflow_dispatch"]["inputs"]["index"]
    assert target["default"] == "verify"
    assert set(target["options"]) == {"verify", "testpypi", "pypi"}
    assert workflow["permissions"] == {"actions": "read", "contents": "read"}
    verify = workflow["jobs"]["verify"]
    publish = workflow["jobs"]["publish"]
    assert "github.ref == 'refs/heads/main'" in verify["if"]
    assert publish["needs"] == "verify"
    assert publish["if"] == "inputs.index == 'testpypi' || inputs.index == 'pypi'"
    assert publish["environment"]["name"] == "${{ inputs.index }}"
    assert publish["permissions"] == {"actions": "read", "id-token": "write"}
    handoff = next(step for step in verify["steps"] if "upload-artifact@" in step.get("uses", ""))
    receipt = next(
        step for step in publish["steps"] if "download-artifact@" in step.get("uses", "")
    )
    assert handoff["if"] == publish["if"]
    assert handoff["with"]["name"] == receipt["with"]["name"]


def test_trusted_workflow_selects_the_current_frozen_sdk_only(release):
    path = ROOT / ".github/workflows/alpha21-pypi-publish.yml"
    workflow = path.read_text()
    assert "python tools/check_sdk_publication.py" in workflow
    assert "actions/checkout@" not in workflow.split("\n  publish:", 1)[1]
    assert all(workflow.count(name) == 2 for name in release.SDK_FILES)
    assert "relf_local_documents_example" not in workflow
    manifest = json.loads((ROOT / "tools/unified_candidate_artifacts.json").read_text())
    assert release.VERSION == manifest["version"]
    assert set(release.SDK_FILES) == {
        key for key in manifest["artifacts"] if key.startswith("relf_agent-")
    }
