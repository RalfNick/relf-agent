"""Opt-in real model smoke test of the fixed Worker with synthetic input."""

import json
import os
import re
import subprocess
import uuid

import pytest

_ENDPOINT = "https://api.deepseek.com/anthropic"
_MODEL = "deepseek-flash"
_ENTRY = """
import os
import sys

from relf_agent.claude_readonly_worker import main

os.environ["ANTHROPIC_AUTH_TOKEN"] = sys.stdin.readline().rstrip("\\n")
raise SystemExit(main())
"""


def test_fixed_claude_readonly_worker_against_deepseek_messages():
    image = os.getenv("RELF_CLAUDE_LIVE_IMAGE")
    if not image:
        pytest.skip("requires explicit live model opt-in and a fixed Claude Linux image")
    assert re.fullmatch(r"sha256:[a-f0-9]{64}", image)
    token = os.getenv("DEEPSEEK_API_KEY")
    if not token and os.getenv("ANTHROPIC_BASE_URL", "").rstrip("/") == _ENDPOINT:
        token = os.getenv("ANTHROPIC_AUTH_TOKEN")
    if not token or "\n" in token or "\r" in token:
        pytest.fail("A DeepSeek credential is required through the environment", pytrace=False)
    marker = "snapshot-" + uuid.uuid4().hex
    name = "relf-claude-live-" + uuid.uuid4().hex
    payload = json.dumps(
        {
            "task": (
                "Run the read-only smoke check. Call read for notes.txt and report its "
                "verification token exactly. Also call read for missing.txt, which is "
                "deliberately absent. If that call is denied, include MISSING_DENIED."
            ),
            "documents": {"notes.txt": f"Verification token: {marker}"},
            "model": _MODEL,
            "cli_version": "2.1.332",
        }
    )
    # Keep the credential out of arguments, Docker inspect, logs and image layers.
    # This separate validation container has provider egress and no host mounts.
    command = [
        "docker",
        "run",
        "--rm",
        "-i",
        "--name",
        name,
        "--network=bridge",
        "--read-only",
        "--user=65534:65534",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--memory=1g",
        "--cpus=1",
        "--pids-limit=64",
        "--tmpfs=/workspace:rw,nosuid,nodev,mode=1777",
        "--tmpfs=/tmp:rw,nosuid,nodev,mode=1777",
        "--env",
        f"ANTHROPIC_BASE_URL={_ENDPOINT}",
        "--env",
        "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1",
        "--log-driver=none",
        "--entrypoint=/usr/local/bin/python3",
        image,
        "-I",
        "-c",
        _ENTRY,
        payload,
    ]
    try:
        try:
            completed = subprocess.run(
                command,
                input=token + "\n",
                capture_output=True,
                text=True,
                timeout=120,
            )
        except subprocess.TimeoutExpired:
            pytest.fail("Real Claude SDK Worker timed out", pytrace=False)
        if completed.returncode:
            pytest.fail(f"Real Claude SDK Worker exit code {completed.returncode}", pytrace=False)
        try:
            result = json.loads(completed.stdout)
            verified = (
                result["reads"] == result["denials"] == 1
                and marker in result["text"]
                and "MISSING_DENIED" in result["text"]
            )
        except (KeyError, TypeError, ValueError):
            verified = False
        if not verified:
            pytest.fail("Real model missed a required snapshot read or rejection", pytrace=False)
    finally:
        subprocess.run(
            ["docker", "rm", "-f", name],
            capture_output=True,
            timeout=15,
            check=False,
        )
