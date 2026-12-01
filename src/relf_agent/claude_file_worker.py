"""Stage exactly one Claude-generated replacement in the container's tmpfs."""

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

from . import claude_readonly_worker as worker
from .errors import ValidationError
from .workspace import _utf8

FILE = "target.txt"
MAX_FILE_BYTES = 3072


def file_text(value):
    data = _utf8(value, "Claude editable text", max_bytes=MAX_FILE_BYTES)
    if any(char not in "\n\t" and not char.isprintable() for char in value):
        raise ValidationError("Claude editable text requires printable UTF-8 with LF and tabs")
    return data


def _object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValidationError("Claude file change has duplicate JSON keys")
    return result


def replacement(text):
    raw = text.strip()
    if raw.startswith("```json\n") and raw.endswith("\n```"):
        raw = raw[len("```json\n") : -len("\n```")]
    try:
        value = json.loads(raw, object_pairs_hook=_object)
    except (ValueError, RecursionError):
        raise ValidationError(
            "Claude must return exactly one replacement text JSON object"
        ) from None
    if type(value) is not dict or set(value) != {"text"}:
        raise ValidationError("Claude must return exactly one replacement text JSON object")
    return file_text(value["text"])


def original_file(payload):
    documents = payload["documents"]
    if set(documents) != {FILE}:
        raise ValidationError("Claude file editing requires exactly one isolated snapshot")
    return file_text(documents[FILE])


def _stage(root, payload, invoke):
    before = original_file(payload)
    path = root / FILE
    with path.open("x+b") as editable:
        editable.write(before)
        editable.flush()
        model = worker.validate_result(invoke(payload))
        if not model["reads"] or model["denials"]:
            raise ValidationError("Claude must read only the original editable file")
        after = replacement(model["text"])
        if after == before:
            raise ValidationError("Claude produced no file change")
        if not os.path.samestat(os.fstat(editable.fileno()), path.lstat()):
            raise ValidationError("Original isolated file was replaced")
        editable.seek(0)
        editable.write(after)
        editable.truncate()
        editable.seek(0)
        staged = editable.read(MAX_FILE_BYTES + 1)
        if staged != after:
            raise ValidationError("Isolated Claude file differs from its staging evidence")
    candidate = {
        "base_sha256": hashlib.sha256(before).hexdigest(),
        "sha256": hashlib.sha256(staged).hexdigest(),
        "text": staged.decode("utf-8"),
    }
    return worker.validate_result(
        {
            **model,
            "text": json.dumps(candidate, ensure_ascii=False, separators=(",", ":")),
        }
    )


def _invoke(payload):
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-m",
            "relf_agent.claude_model_channel",
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        ],
        capture_output=True,
        check=True,
    )
    if len(result.stdout) > 65536:
        raise ValidationError("Claude Worker response exceeds its staging allowance")
    return json.loads(result.stdout)


def main():
    try:
        if len(sys.argv) != 2:
            raise ValidationError("Claude edit Worker requires its original frozen payload")
        payload = worker.validate_payload(json.loads(sys.argv[1]))
        result = _stage(Path("/workspace"), payload, _invoke)
        print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
        return 0
    except Exception:
        print("Claude isolated file staging failed", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
