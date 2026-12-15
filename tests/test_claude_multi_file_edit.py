import asyncio
import hashlib
import json

import pytest

from relf_agent import InMemoryWritableWorkspace, Scope
from relf_agent.errors import ValidationError
from relf_agent.types import canonical, digest


def test_multi_file_worker_stages_each_selected_slot(tmp_path):
    from relf_agent.claude_multi_file_worker import _stage, slot_name

    names = tuple(slot_name(i) for i in range(2))
    documents = dict(zip(names, ("first\n", "second\n"), strict=True))

    def model(payload):
        assert {name: (tmp_path / name).read_text() for name in names} == documents
        return {
            "text": json.dumps({"files": {names[1]: "SECOND\n", names[0]: "FIRST\n"}}),
            "reads": 2,
            "denials": 0,
        }

    result = json.loads(_stage(tmp_path, {"documents": documents}, model)["text"])
    assert [item["text"] for item in result["files"]] == ["FIRST\n", "SECOND\n"]
    assert {path.name: path.read_text() for path in tmp_path.iterdir()} == {
        names[0]: "FIRST\n",
        names[1]: "SECOND\n",
    }


@pytest.mark.parametrize("case", ["extra", "missing", "duplicate", "unchanged", "oversize"])
def test_multi_file_worker_rejects_incomplete_or_ambiguous_batches(tmp_path, case):
    from relf_agent.claude_multi_file_worker import _stage, slot_name

    first, second = (slot_name(i) for i in range(2))
    documents = {first: "first", second: "second"}
    edited = {first: "FIRST", second: "SECOND"}
    if case == "extra":
        edited["outside.txt"] = "outside"
    elif case == "missing":
        del edited[second]
    elif case == "unchanged":
        edited[second] = "second"
    elif case == "oversize":
        edited[second] = "x" * 1025
    answer = json.dumps({"files": edited})
    if case == "duplicate":
        answer = answer.replace('"FIRST"', '"FIRST", ' + json.dumps(first) + ': "SECOND"')
    with pytest.raises(ValidationError):
        _stage(
            tmp_path,
            {"documents": documents},
            lambda _: {"text": answer, "reads": 2, "denials": 0},
        )
    assert {path.name: path.read_text() for path in tmp_path.iterdir()} == documents


def test_capture_preserves_order_and_rejects_case_aliases():
    from relf_agent.claude_multi_file_edit import capture_claude_files_baseline

    workspace = InMemoryWritableWorkspace({"alpha": "a", "beta": "b"}, version="test")
    try:
        baseline = capture_claude_files_baseline(workspace, Scope(), ["beta", "alpha"])
        assert [item["path"] for item in baseline["snapshots"]] == ["beta", "alpha"]
        with pytest.raises(ValidationError):
            capture_claude_files_baseline(workspace, Scope(), ["alpha", "ALPHA"])
    finally:
        workspace.close()


def test_second_file_requires_the_first_files_exact_receipt():
    from relf_agent.claude_multi_file_edit import _BatchProvider, capture_claude_files_baseline

    scope = Scope()
    workspace = InMemoryWritableWorkspace({"alpha": "a", "beta": "b"}, version="test")
    try:
        baseline = capture_claude_files_baseline(workspace, scope, ["beta", "alpha"])
        candidates = [
            {
                "base_sha256": snapshot["sha256"],
                "sha256": hashlib.sha256(text.encode()).hexdigest(),
                "text": text,
            }
            for snapshot, text in zip(baseline["snapshots"], ("B", "A"), strict=True)
        ]
        first = workspace.write_text(
            scope,
            "beta",
            "B",
            expected_version=baseline["snapshots"][0]["version"],
            effect_key="first",
        )
        carry = {
            "kind": "claude-multi-file-edit-v1",
            "baseline": digest(baseline),
            "files": candidates,
            "receipts": [first],
        }
        provider = _BatchProvider(baseline, 1)
        tools = [{"function": {"name": "workspace_write_text"}}]

        def propose(state):
            return asyncio.run(
                provider.complete(
                    [
                        {"role": "system", "content": "Publish."},
                        {"role": "user", "content": canonical(state)},
                    ],
                    tools,
                )
            )

        decision = propose(carry)
        assert decision.tool_calls[0].arguments == {
            "path": "alpha",
            "text": "A",
            "expected_version": baseline["snapshots"][1]["version"],
        }
        with pytest.raises(ValidationError):
            propose({**carry, "receipts": []})
        with pytest.raises(ValidationError):
            propose({**carry, "receipts": [{**first, "path": "alpha"}]})
        assert workspace.read_text(scope, "alpha")["text"] == "a"
    finally:
        workspace.close()
