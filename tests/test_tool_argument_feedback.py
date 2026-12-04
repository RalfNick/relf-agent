"""Invalid batches can be corrected without dispatching any original tool call."""

import asyncio
import os
import uuid
from contextlib import asynccontextmanager
from dataclasses import asdict, replace

import pytest

import relf_agent as r

from .test_record_stream import approved, pending_count

PRIVATE = "synthetic-invalid-value"
PROMPT = "Tool argument validation: "


class Provider:
    identity = {"kind": "tool-schema-feedback-test", "version": "1"}

    def __init__(self, *, retry_invalid=False, unknown=False):
        self.messages = []
        self.retry_invalid = retry_invalid
        self.unknown = unknown

    async def complete(self, messages, tools):
        self.messages.append(messages)
        if any(message["role"] == "tool" for message in messages):
            return r.ModelResponse("finished")
        feedback = [item for item in messages if str(item.get("content")).startswith(PROMPT)]
        if feedback and not self.retry_invalid:
            assert feedback[-1]["role"] == "user"
            assert "transfer" in feedback[-1]["content"] and PRIVATE not in str(messages)
            return r.ModelResponse(tool_calls=(r.ToolCall("transfer", {"amount": 5}, "corrected"),))
        other = "unregistered" if self.unknown else "check"
        return r.ModelResponse(
            tool_calls=(
                r.ToolCall("transfer", {"amount": PRIVATE}, "original"),
                r.ToolCall(other, {}, "sibling"),
            )
        )


class ContinuationProvider(Provider):
    @property
    def continuation_identity(self):
        from relf_agent.types import digest

        return {"protocol": "history-signature-1", "owner_digest": digest(self.identity)}

    async def complete(self, messages, tools):
        from relf_agent.model_continuation import ContinuedModelResponse, ModelContinuation
        from relf_agent.types import digest

        response = await super().complete(messages, tools)
        if not response.tool_calls or response.tool_calls[0].call_id != "original":
            return response
        return ContinuedModelResponse(
            tool_calls=response.tool_calls,
            continuation=ModelContinuation(
                **self.continuation_identity,
                decision_digest=digest(
                    {"output": None, "tool_calls": [asdict(call) for call in response.tool_calls]}
                ),
                data={"fixture": "original-native-evidence"},
            ),
        )


def tools_for(effects):
    tools = r.ToolRegistry()

    @tools.tool(effect="idempotent_write", requires_approval=True)
    async def transfer(amount: int) -> dict:
        effects.append(amount)
        return {"transferred": amount}

    @tools.tool(effect="read_only")
    async def check() -> dict:
        effects.append("check")
        return {}

    return tools


def declaration(max_corrections=1):
    return r.AgentSpec(
        "payer", "Pay safely.", ("transfer", "check"), max_argument_corrections=max_corrections
    )


def tool_actions(snapshot):
    return [action for action in snapshot.actions if action["kind"] == "tool"]


def assert_first_response(snapshot):
    original = next(action for action in snapshot.actions if action["kind"] == "model")
    assert original["status"] == "rejected"
    assert original["received_response"]["tool_calls"][0]["arguments"] == {"amount": PRIVATE}
    assert original["argument_feedback"] == ["transfer"]


@pytest.mark.parametrize("case", ["disabled", "exhausted", "unauthorized", "decision_limit"])
def test_feedback_does_not_extend_the_budget_or_authorization(tmp_path, case):
    async def run():
        provider = Provider(retry_invalid=True, unknown=case == "unauthorized")
        effects = []
        with r.LocalEngine(
            r.SQLiteStore(tmp_path / "runs.sqlite"),
            providers={"default": provider},
            tools=tools_for(effects),
        ) as engine:
            spec = declaration(0 if case == "disabled" else 1)
            if case == "decision_limit":
                spec = replace(spec, max_decisions=1)
            run = engine.submit(spec, "task", command_id="original")
            done = await engine.drive(run.run_id)
            expected = "authorization_denied" if case == "unauthorized" else "validation_error"
            assert done.state == "failed" and done.error["code"] == expected
            assert not effects and not tool_actions(done)
            assert len(provider.messages) == (2 if case == "exhausted" else 1)
            assert sum("argument_feedback" in action for action in done.actions) == (
                1 if case == "exhausted" else 0
            )

    asyncio.run(run())


def test_recorded_feedback_can_continue_after_reopening_sqlite(tmp_path):
    async def run():
        provider, effects = Provider(), []
        options = {
            "providers": {"default": provider},
            "tools": tools_for(effects),
            "context_assembler": r.BudgetedContextAssembler(),
        }
        db = tmp_path / "runs.sqlite"
        with r.LocalEngine(r.SQLiteStore(db), **options) as engine:
            handle = engine.submit(declaration(), "task", command_id="original")
            await engine._model(handle.run_id)
            original = engine.status(handle.run_id)
            assert_first_response(original)
            assert not tool_actions(original) and not effects and len(provider.messages) == 1

        with r.LocalEngine(r.SQLiteStore(db), **options) as engine:
            async with r.Runtime(engine) as host:
                handle = await host.aattach(host.reference(handle.run_id))
                await handle.resume()
                (target,) = await pending_count(handle, 1, state="waiting_approval")
                assert_first_response((await handle.wait(wait_timeout=0)).snapshot)
                assert not effects
                await approved(host, target)
                done = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
                assert (done.state, done.result) == ("succeeded", "finished"), done
                assert effects == [5] and len(provider.messages) == 3

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("continuation", [False, True])
def test_worker_replacement_preserves_corrected_approval_and_original_response(
    tmp_path, continuation
):
    async def run():
        from temporalio.client import Client

        from .test_temporal_engine import JournalContractFixture

        provider, effects = ContinuationProvider() if continuation else Provider(), []
        execution = r.TemporalRuntime(
            providers={"default": provider},
            tools=tools_for(effects),
            journal=JournalContractFixture(),
            model_continuation=continuation,
        )
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "argument-feedback-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("argument-feedback", queue),
            release=execution.orchestration_release,
            activity_timeout=10,
        )

        @asynccontextmanager
        async def opened():
            async with (
                r.build_temporal_worker(client, task_queue=queue, runtime=execution),
                r.Runtime.from_temporal(engine) as host,
            ):
                yield host

        try:
            async with opened() as host:
                handle = await host.create_agent(declaration()).submit(
                    "task", command_id="original"
                )
                (target,) = await pending_count(handle, 1, state="waiting_approval")
                ref = handle.ref
                pending = await handle.status()
                assert_first_response(pending)
                if continuation:
                    original = next(a for a in pending.actions if a["kind"] == "model")
                    assert original["received_response"]["continuation"]["data"] == {
                        "fixture": "original-native-evidence"
                    }
                assert [action["arguments"] for action in tool_actions(pending)] == [{"amount": 5}]
                assert not effects and len(provider.messages) == 2
            async with opened() as host:
                handle = await host.aattach(ref)
                assert await handle.pending() == [target]
                await approved(host, target)
                done = (await handle.wait(wait_timeout=20, terminal_only=True)).snapshot
                assert (done.state, done.result) == ("succeeded", "finished"), done
            assert effects == [5] and len(provider.messages) == 3
            history = await client.get_workflow_handle(ref.run_id).fetch_history()
            (tmp_path / "feedback-history.json").write_text(history.to_json(), encoding="utf-8")
            await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 90))
