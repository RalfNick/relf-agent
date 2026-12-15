"""The host can configure rejection feedback before discovering or invoking tools."""

import asyncio
import json
import os
import uuid
from contextlib import AsyncExitStack, ExitStack

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .http_tool_fixture import endpoint
from .mcp_http_fixture import peer
from .test_approval_feedback import FEEDBACK
from .test_cli_tool_configuration import config as cli_config
from .test_http_tool_configuration import config as http_config
from .test_mcp_http import business_calls
from .test_mcp_http_configuration import config as mcp_config
from .test_team_handoffs import BILLING_INPUT, CARRY, TASK, finish, instruction

ADAPTERS = ("http-json", "cli-json", "mcp-http")


def declaration(adapter, root, url):
    if adapter == "http-json":
        config = http_config(url)
        policy = config["tools"][0]["policy"]
    elif adapter == "cli-json":
        config = cli_config(root)
        policy = config["tools"][0]["policy"]
    else:
        config = mcp_config(url)
        policy = config["servers"][0]["policies"]["read"]
    return {"adapter": adapter, "config": config}, policy


@pytest.mark.parametrize("adapter", ADAPTERS)
@pytest.mark.parametrize(
    ("mode", "approval", "error"),
    [
        ("model_feedback", True, None),
        ("model_feedback", False, "explicit approval"),
        ("unsupported", True, "Unknown approval rejection policy"),
    ],
)
def test_profile_checks_source_rejection_policy_before_discovery(
    tmp_path, adapter, mode, approval, error
):
    declared, policy = declaration(adapter, tmp_path, "http://127.0.0.1:1/fixed")
    policy.update(approval_rejection=mode, requires_approval=approval)
    if error:
        with pytest.raises(ValidationError, match=error):
            r.ComponentRegistry().prepare("tools", declared)
    else:
        r.ComponentRegistry().prepare("tools", declared)


class Provider:
    identity = {"kind": "source-approval-feedback-fixture", "version": "1"}

    def __init__(self, calls):
        self.calls = calls

    async def complete(self, messages, tools):
        feedback = [
            (message["tool_call_id"], json.loads(message["content"]))
            for message in messages
            if message["role"] == "tool"
        ]
        self.calls.append(feedback)
        if not feedback:
            (tool,) = tools
            return r.ModelResponse(
                tool_calls=[r.ToolCall(tool["function"]["name"], {"value": 7}, "read")]
            )
        return r.ModelResponse(output=feedback[-1][1])


@pytest.mark.parametrize("adapter", ADAPTERS)
def test_declared_source_rejection_can_resume_after_reopening_sqlite(tmp_path, adapter):
    with ExitStack() as stack:
        if adapter == "http-json":
            url, calls, _, _ = stack.enter_context(endpoint())
            url += "/normal"

            def invoked():
                return bool(calls)
        elif adapter == "mcp-http":
            url, calls, _, _ = stack.enter_context(peer("sse"))

            def invoked():
                return bool(business_calls(calls))
        else:
            url = ""
            invoked = (tmp_path / "pid").exists
        declared, policy = declaration(adapter, tmp_path, url)
        policy.update(approval_rejection="model_feedback", requires_approval=True)
        task = r.AgentSpec("query", "Use the declared source", (adapter.split("-")[0] + "_read",))
        model_calls = []
        factories = r.ComponentRegistry()
        factories.register("provider", "feedback-test", lambda cfg, ctx: Provider(model_calls))
        profile = r.RuntimeProfile(
            "configured-feedback",
            "1",
            {"default": {"adapter": "feedback-test"}},
            {"tools": declared},
        )
        builder = r.RuntimeBuilder(factories, base_dir=tmp_path)
        db = tmp_path / "runs.sqlite"

        async def run():
            async with await builder.abuild(profile, db) as original:
                handle = original.submit(task, "read", command_id="start")
                paused = await original.drive(handle.run_id)
                assert paused.state == "waiting_approval", paused.error
                (target,) = paused.pending
                assert not invoked()
                args = (handle.run_id, target["action_id"], target["digest"])
                receipt = original.approve(*args, command_id="deny", approved=False)
                assert model_calls == [[]]
            async with await builder.abuild(profile, db) as restored:
                assert restored.approve(*args, command_id="deny", approved=False) == receipt
                done = await restored.drive(handle.run_id)
                assert done.state == "succeeded" and done.result == FEEDBACK, done.error
                original = next(action for action in done.actions if action["id"] == args[1])
                assert original["approval_feedback"] is True and original["attempts"] == []
                assert model_calls == [[], [("read", FEEDBACK)]] and not invoked()

        asyncio.run(asyncio.wait_for(run(), timeout=20))


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)
def test_temporal_declared_tool_rejection_routes_a_typed_team_to_review(tmp_path):
    from temporalio.client import Client

    from relf_agent.temporal import replay_temporal_history

    review = {"case": CARRY["case"], "reason": "approval_rejected"}
    result = {"status": "manual_review", **review}
    review_schema = {
        "type": "object",
        "properties": {"case": {"type": "string"}, "reason": {"const": "approval_rejected"}},
        "required": ["case", "reason"],
        "additionalProperties": False,
    }
    calls, model_calls = [], []

    class HandoffProvider(Provider):
        def __init__(self, member):
            super().__init__(model_calls)
            self.member = member
            self.identity = {**self.identity, "member": member}

        async def complete(self, messages, tools):
            body = json.loads(
                next(message["content"] for message in messages if message["role"] == "user")
            )
            calls.append((self.member, body))
            if self.member == "intake":
                assert body == TASK
                return r.ModelResponse(output=instruction("billing", CARRY))
            if self.member == "review":
                assert body == review
                assert not tools
                assert "private source note" not in json.dumps(messages)
                return r.ModelResponse(output=finish(result))
            assert body == CARRY
            assert "private source note" not in json.dumps(messages)
            response = await super().complete(messages, tools)
            if not response.tool_calls:
                assert response.output == FEEDBACK
                return r.ModelResponse(output=instruction("review", review))
            return response

    with endpoint() as (url, tool_calls, _, _):
        declared, policy = declaration("http-json", tmp_path, url + "/normal")
        policy.update(approval_rejection="model_feedback", requires_approval=True)
        factories = r.ComponentRegistry()
        factories.register(
            "provider", "source-handoff", lambda cfg, ctx: HandoffProvider(cfg["member"])
        )
        members = ("intake", "billing", "review")
        targets = {"intake": ["billing"], "billing": ["review"], "review": []}
        profile = r.TemporalProfile(
            "configured-feedback",
            "1",
            {
                member: {"adapter": "source-handoff", "config": {"member": member}}
                for member in members
            },
            {"tools": declared, "team_strategies": {"adapter": "handoff"}},
        )
        definition = r.TeamSpec(
            "account",
            {
                member: r.AgentSpec(
                    member,
                    "Process the support case",
                    tools=("http_read",) if member == "billing" else (),
                    provider=member,
                    output_schema=r.HandoffTeam.output_schema(*targets[member]),
                )
                for member in members
            },
            strategy="handoff",
            strategy_config={
                "entry": "intake",
                "routes": targets,
                "input_schemas": {"billing": BILLING_INPUT, "review": review_schema},
            },
            child_budget=8,
        )

        async def run():
            client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            queue = "source-feedback-" + uuid.uuid4().hex
            scope = r.Scope("source-feedback", queue)
            builder = r.TemporalRuntimeBuilder(factories, base_dir=tmp_path)
            async with AsyncExitStack() as stack:
                first = await builder.abuild(profile, scope=scope)
                stack.push_async_callback(first.aclose)
                await first.start_worker(client, task_queue=queue)
                engine = first.create_engine(client, task_queue=queue, activity_timeout=10)
                async with r.Runtime.from_temporal(engine) as host:
                    root = await host.create_agent(definition).submit(TASK, command_id="start")
                    paused = (await root.wait(wait_timeout=20)).snapshot
                    assert paused.state == "waiting_approval", paused.error
                    (target,) = await root.pending()
                    ref = root.ref
                bound_release = first.release
            async with AsyncExitStack() as stack:
                second = await builder.abuild(profile, scope=scope)
                stack.push_async_callback(second.aclose)
                assert second.release == bound_release
                await second.start_worker(client, task_queue=queue)
                engine = second.create_engine(client, task_queue=queue, activity_timeout=10)
                async with r.Runtime.from_temporal(engine) as host:
                    root = await host.aattach(ref)
                    assert await root.pending() == [target]
                    billing_ref = r.RunRef.from_dict(target["ref"])
                    billing = await host.aattach(billing_ref)
                    args = (target["action_id"], target["digest"])
                    receipt = await billing.approve(*args, command_id="deny", approved=False)
                    assert (
                        await billing.approve(*args, command_id="deny", approved=False) == receipt
                    )
                    final = (await root.wait(wait_timeout=25, terminal_only=True)).snapshot
                    assert final.state == "succeeded" and final.result == result, final.error
                    original = next(
                        a for a in (await billing.status()).actions if a["id"] == args[0]
                    )
                    assert original["status"] == "failed" and original["approval_feedback"] is True
                    assert original["attempts"] == [] and "receipt" not in original
                    assert calls == [
                        ("intake", TASK),
                        ("billing", CARRY),
                        ("billing", CARRY),
                        ("review", review),
                    ]
                    assert model_calls == [[], [("read", FEEDBACK)]] and not tool_calls
                    for workflow in (ref.run_id, billing_ref.run_id):
                        history = await client.get_workflow_handle(workflow).fetch_history()
                        (tmp_path / f"{workflow}.json").write_text(history.to_json())
                        await replay_temporal_history(history, namespace=client.namespace)

        asyncio.run(asyncio.wait_for(run(), timeout=75))
