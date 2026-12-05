"""Alpha 21 publication accepts only the original qualified SDK archives."""

import hashlib
import importlib
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def release(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "tools"))
    return importlib.import_module("check_alpha21_publication")


@pytest.fixture
def evidence(release):
    names = (*release.SDK_FILES, "relf_local_documents_example-0.1.0a21.tar.gz")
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
                "id": 470326047,
                "tag_name": "v0.1.0a21",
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


def test_public_install_commands_use_frozen_direct_urls():
    manifest = json.loads((ROOT / "tools/unified_candidate_artifacts.json").read_text())
    if manifest["version"] != "0.1.0a21":
        pytest.skip("a21 is no longer the current installation entry")
    sdk, example = [name for name in manifest["artifacts"] if name.endswith(".whl")]
    release_page = "https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a21"
    prefix = "https://github.com/RalfNick/relf-agent/releases/download/v0.1.0a21/"
    sdk_url = prefix + sdk + "#sha256=" + manifest["artifacts"][sdk]
    example_url = prefix + example + "#sha256=" + manifest["artifacts"][example]
    assert sdk_url in (ROOT / "README.md").read_text()
    delivery = (ROOT / "docs/current-delivery.md").read_text()
    assert sdk_url in delivery and example_url in delivery and release_page in delivery

    for locale in ("zh", "en"):
        directory = ROOT / "website/src/content/guides" / locale
        install = (directory / "installation.md").read_text()
        quickstart = (directory / "quickstart.md").read_text()
        assert sdk_url in install and example_url in install
        assert f"/{locale}/docs/installation/" in quickstart
        baseline = json.loads((ROOT / "website/repository.json").read_text())["ref"]
        assert f"git checkout {baseline}" in install and f"git checkout {baseline}" in quickstart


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
