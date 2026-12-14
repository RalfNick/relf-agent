"""Explicit MCP form rounds can be parked in a trusted host store."""

import asyncio
import json
import subprocess
import sys
from contextlib import aclosing
from dataclasses import replace
from pathlib import Path

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ValidationError

from .mcp_form_fixture import STATE, URI, peer
from .test_mcp import context
from .test_mcp_form_elicitation import REVISION, operations


def policy(**kwargs):
    return r.MCPFormPolicy(version="fixture", allowed_fields=("region", "zone"), **kwargs)


def wire_for(url, **kwargs):
    return r.MCPHTTPTransport(url, version="fixture", protocol_version=REVISION, **kwargs)


def invoke(wire, checkpoint, answers, **overrides):
    arguments = {
        "method": "resources/read",
        "params": {"uri": URI},
        "forms": policy(),
        "context": context(),
        "checkpoint": checkpoint,
        "answers": answers,
    }
    return wire.continue_form_request(**{**arguments, **overrides})


def test_checkpoint_rounds_can_move_between_client_processes(tmp_path):
    with peer(tmp_path, "twice") as url:
        store = tmp_path / "checkpoint.json"
        command = [sys.executable, "-m", "tests.test_mcp_form_resumption", url, str(store)]
        for phase in ("begin", "first", "second"):
            subprocess.run([*command, phase], check=True, timeout=15)

    calls = operations(tmp_path)
    assert [item["params"].get("requestState") for item in calls] == [
        None,
        STATE + "0",
        STATE + "1",
    ]
    assert [item["params"]["arguments"] for item in calls] == [{"value": 7}] * 3
    assert len({item["id"] for item in calls}) == 3
    assert json.loads(store.read_text())["structuredContent"] == {"value": 7}


@pytest.mark.parametrize(
    "method,params", [("resources/read", {"uri": URI}), ("prompts/get", {"name": "review"})]
)
def test_checkpoint_binds_original_call_and_validates_replies(tmp_path, method, params):
    async def run(url):
        async with aclosing(wire_for(url)) as wire:
            forms, owner = policy(), context()
            result = await wire.begin_form_request(method, params, forms=forms, context=owner)
            assert isinstance(result, r.MCPFormCheckpoint)
            assert "requestState" not in repr(result)
            assert result.forms[0]["key"] == "region"
            checkpoint = r.MCPFormCheckpoint.from_dict(result.to_dict(), forms=forms)
            replies = {"region": {"action": "accept", "content": {"region": "west"}}}
            for changes in (
                {"method": "prompts/get" if method == "resources/read" else "resources/read"},
                {
                    "params": {"name": "other"}
                    if method == "prompts/get"
                    else {"uri": "memo://other"}
                },
                {"context": replace(owner, action_id="different")},
                {"context": replace(owner, scope=r.Scope("other", "project"))},
                {"forms": r.MCPFormPolicy(version="different", allowed_fields=["region"])},
            ):
                arguments = dict(method=method, params=params, forms=forms, context=owner)
                with pytest.raises(DefinitionMismatch):
                    await wire.continue_form_request(
                        **(arguments | changes), checkpoint=checkpoint, answers=replies
                    )
            for invalid in ({}, {"region": {"action": "accept", "content": {"region": "bad"}}}):
                with pytest.raises(r.ToolSourceError):
                    await wire.continue_form_request(
                        method,
                        params,
                        forms=forms,
                        context=owner,
                        checkpoint=checkpoint,
                        answers=invalid,
                    )
            corrupt = checkpoint.to_dict()
            corrupt["round"] = 0
            with pytest.raises(ValidationError):
                r.MCPFormCheckpoint.from_dict(corrupt, forms=forms)
            result = await wire.continue_form_request(
                method, params, forms=forms, context=owner, checkpoint=checkpoint, answers=replies
            )
            assert result["resultType"] == "complete"

    with peer(tmp_path, "one") as url:
        asyncio.run(run(url))
    assert [item["method"] for item in operations(tmp_path)] == [method, method]


def test_checkpoint_revalidates_remote_descriptor_before_resumption(tmp_path):
    async def run(url):
        async with aclosing(wire_for(url)) as wire:
            (tool,) = await r.MCPToolSource(wire).list_tools()
            params = {"name": "apply", "arguments": {"value": 7}}
            keywords = {"forms": policy(), "context": context(), "expected_tool": tool.to_dict()}
            checkpoint = await wire.begin_form_request("tools/call", params, **keywords)
            (tmp_path / "drift").touch()
            with pytest.raises(DefinitionMismatch):
                await wire.continue_form_request(
                    "tools/call",
                    params,
                    checkpoint=checkpoint,
                    answers={"region": {"action": "accept", "content": {"region": "west"}}},
                    **keywords,
                )

    with peer(tmp_path, "one") as url:
        asyncio.run(run(url))
    assert len(operations(tmp_path)) == 1


@pytest.mark.parametrize("mode", ["missing-state", "mixed", "unsupported-pattern"])
def test_checkpoint_rejects_missing_state_and_unapproved_input(tmp_path, mode):
    async def run(url):
        async with aclosing(wire_for(url)) as wire:
            with pytest.raises(r.ToolSourceError):
                await wire.begin_form_request(
                    "resources/read", {"uri": URI}, forms=policy(), context=context()
                )

    with peer(tmp_path, mode) as url:
        asyncio.run(run(url))
    assert len(operations(tmp_path)) == 1


def test_checkpoint_round_limit_and_lost_receipt_never_repost(tmp_path):
    async def run(url):
        async with aclosing(wire_for(url)) as wire:
            first = await wire.begin_form_request(
                "resources/read", {"uri": URI}, forms=policy(max_rounds=1), context=context()
            )
            with pytest.raises(r.ToolSourceError):
                await invoke(
                    wire,
                    first,
                    {"region": {"action": "accept", "content": {"region": "west"}}},
                    forms=policy(max_rounds=1),
                )

    for mode in ("loop", "continuation-lost"):
        root = tmp_path / mode
        root.mkdir()
        with peer(root, mode) as url:
            asyncio.run(run(url))
        assert len(operations(root)) == 2


async def process_round(url, store, phase):
    async with aclosing(wire_for(url)) as wire:
        (tool,) = await r.MCPToolSource(wire).list_tools()
        forms = policy()
        params = {"name": "apply", "arguments": {"value": 7}}
        fixed = {"forms": forms, "context": context(), "expected_tool": tool.to_dict()}
        if phase == "begin":
            evidence = await wire.begin_form_request("tools/call", params, **fixed)
        else:
            checkpoint = r.MCPFormCheckpoint.from_dict(json.loads(store.read_text()), forms=forms)
            key = "region" if phase == "first" else "zone"
            assert [form["key"] for form in checkpoint.forms] == [key]
            evidence = await wire.continue_form_request(
                "tools/call",
                params,
                checkpoint=checkpoint,
                answers={key: {"action": "accept", "content": {key: "west"}}},
                **fixed,
            )
        store.write_text(json.dumps(evidence.to_dict() if phase != "second" else evidence))


if __name__ == "__main__":
    asyncio.run(process_round(sys.argv[1], Path(sys.argv[2]), sys.argv[3]))


def test_manual_mcp_form_policy_is_callback_free():
    assert policy().identity["allowed_fields"] == ["region", "zone"]
