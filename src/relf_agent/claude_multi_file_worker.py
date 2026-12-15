"""Materialize a bounded ordered file batch inside the isolated workspace."""

import hashlib
import json
import os
import sys
from contextlib import ExitStack
from pathlib import Path

from . import claude_file_worker as file
from . import claude_readonly_worker as worker
from .errors import ValidationError

MIN_FILES = 2
MAX_FILES = 3
MAX_FILE_BYTES = 1024


def slot_name(index):
    return f"file-{index + 1}.txt"


def file_bytes(value):
    body = file.file_text(value)
    if len(body) > MAX_FILE_BYTES:
        raise ValidationError("Claude batch file exceeds its byte allowance")
    return body


def originals(payload):
    documents = payload["documents"]
    names = [slot_name(index) for index in range(len(documents))]
    if not MIN_FILES <= len(documents) <= MAX_FILES or set(documents) != set(names):
        raise ValidationError("Claude batch requires its exact isolated file slots")
    return {name: file_bytes(documents[name]) for name in names}


def replacements(output, before):
    text = output.strip()
    if text.startswith("```json\n") and text.endswith("\n```"):
        text = text[len("```json\n") : -len("\n```")]
    try:
        value = json.loads(text, object_pairs_hook=file._object)
    except (ValueError, RecursionError):
        raise ValidationError("Claude batch response requires one files object") from None
    if (
        type(value) is not dict
        or set(value) != {"files"}
        or type(value["files"]) is not dict
        or set(value["files"]) != set(before)
    ):
        raise ValidationError("Claude batch response differs from the selected file slots")
    after = {name: file_bytes(value["files"][name]) for name in before}
    if any(after[name] == data for name, data in before.items()):
        raise ValidationError("Claude batch requires a change to each selected file")
    return after


def _stage(root, payload, invoke):
    before = originals(payload)
    with ExitStack() as stack:
        handles = {}
        for name, data in before.items():
            handle = handles[name] = stack.enter_context((root / name).open("x+b"))
            handle.write(data)
            handle.flush()
        result = worker.validate_result(invoke(payload))
        if result["reads"] < len(before) or result["denials"]:
            raise ValidationError("Claude batch requires evidence from the selected snapshots")
        after = replacements(result["text"], before)
        if any(
            not os.path.samestat(os.fstat(handle.fileno()), (root / name).lstat())
            for name, handle in handles.items()
        ):
            raise ValidationError("An original isolated file was replaced")
        candidates = []
        for name, handle in handles.items():
            handle.seek(0)
            handle.write(after[name])
            handle.truncate()
            handle.seek(0)
            staged = handle.read(MAX_FILE_BYTES + 1)
            if staged != after[name]:
                raise ValidationError("Claude batch staging evidence differs from the file")
            candidates.append(
                {
                    "base_sha256": hashlib.sha256(before[name]).hexdigest(),
                    "sha256": hashlib.sha256(staged).hexdigest(),
                    "text": staged.decode("utf-8"),
                }
            )
    return worker.validate_result(
        {
            **result,
            "text": json.dumps({"files": candidates}, ensure_ascii=False, separators=(",", ":")),
        }
    )


def main():
    try:
        if len(sys.argv) != 2:
            raise ValidationError("Claude edit Worker requires its original frozen payload")
        payload = worker.validate_payload(json.loads(sys.argv[1]))
        result = _stage(Path("/workspace"), payload, file._invoke)
        print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
        return 0
    except Exception:
        print("Claude isolated file batch staging failed", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
