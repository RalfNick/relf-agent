"""Prepare the original, qualified a21 SDK archives for a separate upload job."""

import argparse
import hashlib
import json
import os
import subprocess
import urllib.request
from pathlib import Path

from stage_alpha1_candidate import MAX_ASSET_BYTES, AssetRedirect

REPOSITORY = "RalfNick/relf-agent"
REPOSITORY_ID = 1405169929
VERSION = "0.1.0a21"
TAG = "v" + VERSION
RELEASE_ID = 470326047
RELEASE_SHA = "2e6ede54c17b40787bcbc6d2104b6c1c27e05a35"
RUN_ID = 47515321691
RUN_ATTEMPT = 1
RUN_PATH = f"/actions/runs/{RUN_ID}/attempts/{RUN_ATTEMPT}"
JOBS_PATH = RUN_PATH + "/jobs?per_page=100"
TAG_PATH = "/git/ref/tags/" + TAG
RELEASE_PATH = "/releases/tags/" + TAG
DOWNLOAD_PREFIX = f"https://github.com/{REPOSITORY}/releases/download/{TAG}/"
SDK_FILES = (f"relf_agent-{VERSION}-py3-none-any.whl", f"relf_agent-{VERSION}.tar.gz")
REQUIRED_JOBS = {
    "stage-unified-candidate",
    "test (3.11)",
    "test (3.12)",
    "test (3.13)",
    "remote-contracts",
    "remote-contracts / data",
    "remote-contracts / installed",
    "remote-contracts / history",
    "remote-contracts / history-context",
    "remote-contracts / deployment",
    "remote-contracts / composition",
    "remote-contracts / composition-session",
}


def matches(document, expected):
    return all(document.get(key) == value for key, value in expected.items())


def verify_gate(run, result):
    completed = {
        "run_attempt": RUN_ATTEMPT,
        "head_sha": RELEASE_SHA,
        "status": "completed",
        "conclusion": "success",
    }
    expected_run = {
        **completed,
        "id": RUN_ID,
        "workflow_id": 387205463,
        "path": ".github/workflows/ci.yml",
        "event": "workflow_dispatch",
    }
    repository = {"id": REPOSITORY_ID, "full_name": REPOSITORY}
    if not matches(run, expected_run) or any(
        not matches(run.get(field) or {}, repository) for field in ("repository", "head_repository")
    ):
        raise RuntimeError("a21_gate_run_mismatch")

    jobs = result.get("jobs", [])
    count = len(REQUIRED_JOBS)
    if (
        result.get("total_count") != count
        or len(jobs) != count
        or {job["name"] for job in jobs} != REQUIRED_JOBS
        or any(not matches(job, {**completed, "run_id": RUN_ID}) for job in jobs)
    ):
        raise RuntimeError("a21_gate_jobs_mismatch")


def verify_release(tag, release, expected):
    identity = {
        "id": RELEASE_ID,
        "tag_name": TAG,
        "target_commitish": RELEASE_SHA,
        "draft": False,
        "prerelease": True,
    }
    if (
        not matches(tag.get("object") or {}, {"type": "commit", "sha": RELEASE_SHA})
        or not matches(release, identity)
        or not release.get("published_at")
    ):
        raise RuntimeError("a21_public_release_mismatch")

    assets = [asset for asset in release["assets"] if asset.get("name") in expected]
    if len(assets) != len(expected) or {asset["name"] for asset in assets} != set(expected):
        raise RuntimeError("a21_sdk_asset_set_mismatch")
    for asset in assets:
        name, size = asset["name"], asset.get("size")
        if (
            asset.get("state") != "uploaded"
            or asset.get("browser_download_url") != DOWNLOAD_PREFIX + name
            or asset.get("digest") != "sha256:" + expected[name]
            or type(size) is not int
            or not 0 < size <= MAX_ASSET_BYTES
        ):
            raise RuntimeError(f"a21_sdk_asset_metadata_mismatch: {name}")
    return assets


def prepare(manifest, fetch_json, download, output):
    if not matches(manifest, {"version": VERSION, "distribution_name": "relf-agent"}):
        raise RuntimeError("a21_manifest_mismatch")
    expected = {name: manifest["artifacts"][name] for name in SDK_FILES}
    verify_gate(fetch_json(RUN_PATH), fetch_json(JOBS_PATH))
    assets = verify_release(fetch_json(TAG_PATH), fetch_json(RELEASE_PATH), expected)
    blobs = {}
    for asset in assets:
        name, size = asset["name"], asset["size"]
        blob = download(asset["browser_download_url"], size)
        if len(blob) != size or hashlib.sha256(blob).hexdigest() != expected[name]:
            raise RuntimeError(f"a21_sdk_asset_bytes_mismatch: {name}")
        blobs[name] = blob

    output.mkdir()
    for name, blob in blobs.items():
        (output / name).write_bytes(blob)
    return expected


def fetch_json(path):
    headers = {"Accept": "application/vnd.github+json", "User-Agent": "relf-a21-publication"}
    if token := os.environ.get("GITHUB_TOKEN"):
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(
        f"https://api.github.com/repos/{REPOSITORY}{path}", headers=headers
    )
    limit = 2 * 1024 * 1024
    with urllib.request.build_opener(AssetRedirect()).open(request, timeout=30) as response:
        data = response.read(limit + 1)
    if len(data) > limit:
        raise RuntimeError("a21_github_response_too_large")
    return json.loads(data)


def download(url, size):
    request = urllib.request.Request(url, headers={"User-Agent": "relf-a21-publication"})
    with urllib.request.build_opener(AssetRedirect()).open(request, timeout=90) as response:
        return response.read(size + 1)


def frozen_manifest():
    root = Path(__file__).resolve().parents[1]
    subprocess.run(
        ["git", "merge-base", "--is-ancestor", RELEASE_SHA, "HEAD"], cwd=root, check=True
    )
    raw = subprocess.check_output(
        ["git", "show", f"{RELEASE_SHA}:tools/unified_candidate_artifacts.json"], cwd=root
    )
    return json.loads(raw)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(prepare(frozen_manifest(), fetch_json, download, args.output), sort_keys=True))


if __name__ == "__main__":
    main()
