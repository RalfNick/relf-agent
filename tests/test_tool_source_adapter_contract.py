"""ToolSource authors can check actual managed discovery, approval and effects."""

import asyncio
import json
from dataclasses import replace

import pytest

from relf_agent import AdapterContractSuite
from relf_agent.adapter_contract_cli import main


def test_unconfigured_tool_source_check_is_descriptive_and_inert(tmp_path, capsys):
    output = tmp_path / "unused-evidence"
    assert main(["--role", "tool-source", "--evidence-dir", str(output)]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "not_run" and report["profile"] == "core"
    assert [case["case_id"] for case in report["cases"]] == ["T01", "T02", "T03"]
    assert all(case["status"] == "not_verified" for case in report["cases"])
    assert not output.exists()


@pytest.mark.parametrize("profile, case_count", [("core", 3), ("receipts", 4)])
def test_explicit_tool_source_reference_proves_actual_action_contract(
    tmp_path, profile, case_count
):
    from relf_agent import offline_tool_source_fixture

    async def scenario():
        suite = AdapterContractSuite(role="tool-source", profile=profile)
        try:
            return await suite.run(offline_tool_source_fixture(), evidence_dir=tmp_path / profile)
        finally:
            await suite.aclose()

    result = asyncio.run(scenario()).to_dict()
    assert result["status"] == "passed", result
    assert len(result["cases"]) == case_count
    registration, schema, approval, *rest = result["cases"]
    assert registration["observations"]["tool_calls"] == 0
    assert schema["observations"]["tool_calls"] == 0
    assert approval["observations"]["tool_calls"] == 1
    assert approval["observations"]["effect_count"] == 0
    assert approval["execution_authority"] == "local"
    if rest:
        (receipts,) = rest
        assert receipts["observations"]["tool_calls"] == 1
        assert receipts["observations"]["effect_count"] == 1
        assert receipts["observations"]["reconcile_calls"] == 1
    for case in result["cases"]:
        evidence = tmp_path / profile / case["case_id"] / "result.json"
        assert evidence.is_file()


def test_missing_probes_remain_unverified():
    class Fixture:
        async def prepare(self, case_id, workspace):
            return None

    report = asyncio.run(
        AdapterContractSuite(role="tool-source", profile="receipts").run(Fixture())
    ).to_dict()
    assert report["status"] == "incomplete"
    assert [case["code"] for case in report["cases"]] == ["missing_fixture_capability"] * 4


def test_cleanup_retry_uses_original_fixture_after_failure():
    from relf_agent import offline_tool_source_fixture

    prepared, close_attempts = [], []
    reference = offline_tool_source_fixture()

    class Fixture:
        async def prepare(self, case_id, workspace):
            prepared.append(case_id)
            session = await reference.prepare(case_id, workspace)

            async def close():
                close_attempts.append(case_id)
                if len(close_attempts) == 1:
                    raise OSError("Fixture cleanup interrupted")
                await session.aclose()

            return replace(session, aclose=close)

    async def scenario():
        suite = AdapterContractSuite(role="tool-source")
        report = (await suite.run(Fixture())).to_dict()
        assert report["status"] == "failed"
        assert report["cases"][0]["code"] == "cleanup_failed"
        assert suite.pending_cleanup
        assert prepared == ["T01"] and close_attempts == ["T01"]
        await suite.aclose()
        assert not suite.pending_cleanup
        assert prepared == ["T01"] and close_attempts == ["T01", "T01"]

    asyncio.run(scenario())


def test_cancelled_preparation_closes_original_fixture_once():
    from relf_agent import offline_tool_source_fixture

    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()
        reference = offline_tool_source_fixture()
        prepared, closed = [], []

        class Fixture:
            async def prepare(self, case_id, workspace):
                entered.set()
                await release.wait()
                session = await reference.prepare(case_id, workspace)
                prepared.append(case_id)

                async def close():
                    closed.append(case_id)
                    await session.aclose()

                return replace(session, aclose=close)

        suite = AdapterContractSuite(role="tool-source")
        operation = asyncio.create_task(suite.run(Fixture()))
        try:
            async with asyncio.timeout(5):
                await entered.wait()
                operation.cancel()
                await asyncio.sleep(0)
                assert not operation.done()
                release.set()
                with pytest.raises(asyncio.CancelledError):
                    await operation
                assert prepared == closed == ["T01"]
                assert not suite.pending_cleanup
        finally:
            release.set()
            await asyncio.gather(operation, return_exceptions=True)
            await suite.aclose()

    asyncio.run(scenario())


def test_invalid_recovery_audit_fails_receipt_case():
    from relf_agent import offline_tool_source_fixture

    reference = offline_tool_source_fixture()

    class Fixture:
        async def prepare(self, case_id, workspace):
            session = await reference.prepare(case_id, workspace)
            if case_id != "T04":
                return session

            async def audit():
                value = await session.audit()
                if value["reconcile_calls"]:
                    return {**value, "last_effect_key": "different-fixture-key"}
                return value

            return replace(session, audit=audit)

    report = asyncio.run(
        AdapterContractSuite(role="tool-source", profile="receipts").run(Fixture())
    ).to_dict()
    assert report["status"] == "failed"
    assert report["cases"][-1]["code"] == "contract_violation"
    assert report["cases"][-1]["observations"]["effect_count"] == 1
    assert report["cases"][-1]["observations"]["reconcile_calls"] == 1
    assert "different-fixture-key" not in json.dumps(report)


def test_tool_source_suite_accepts_native_a2a_with_peer_generated_task_identity():
    import httpx

    from relf_agent import A2AToolSource, ModelResponse, ToolPolicy, ToolSourceContractSession

    from .test_a2a import make_app
    from .test_a2a_native_receipts import RECEIPT_METHOD, TraceTransport, native_client

    class Fixture:
        async def prepare(self, case_id, workspace):
            async def wakeup(scope, run_id):
                await peer.drive(run_id)

            app, peer, inbox = make_app(
                workspace,
                [ModelResponse(output={"available": 2})],
                wakeup=wakeup,
                enable_v1_jsonrpc=True,
                enable_native_receipts=True,
            )
            commands = []

            class TracedPeer(TraceTransport):
                async def handle_async_request(self, request):
                    if request.method == "POST":
                        event = json.loads(request.content)
                        method, params = event["method"], event["params"]
                        if method == "SendMessage":
                            commands.append(params["message"]["messageId"])
                        elif method == RECEIPT_METHOD:
                            commands.append(params["messageId"])
                    return await super().handle_async_request(request)

            transport = TracedPeer(app, lose_submission=case_id == "T04")
            http = httpx.AsyncClient(transport=transport)
            client = native_client(http)
            source = A2AToolSource(client)

            async def audit():
                return {
                    "tool_calls": sum(method == "SendMessage" for method, *_ in transport.posts),
                    "reconcile_calls": sum(
                        method == RECEIPT_METHOD for method, *_ in transport.posts
                    ),
                    "effect_count": peer.store.conn.execute("SELECT COUNT(*) FROM runs").fetchone()[
                        0
                    ],
                    "last_effect_key": commands[-1] if commands else None,
                }

            async def close():
                await client.aclose()
                await http.aclose()
                peer.close()
                inbox.close()

            try:
                return ToolSourceContractSession(
                    source,
                    "remote_agent",
                    ToolPolicy(
                        "1",
                        effect="queryable_write",
                        effect_key_argument="message_id",
                        reconciler=source.reconcile,
                    ),
                    {"input": {"sku": "A"}},
                    audit=audit,
                    result_schema={
                        "type": "object",
                        "required": ["task_id", "state", "result"],
                        "properties": {
                            "task_id": {"type": "string", "minLength": 1},
                            "state": {"const": "completed"},
                            "result": {"const": {"available": 2}},
                        },
                        "additionalProperties": False,
                    },
                    aclose=close,
                )
            except BaseException:
                await close()
                raise

    result = asyncio.run(
        AdapterContractSuite(role="tool-source", profile="receipts").run(Fixture())
    ).to_dict()
    assert result["status"] == "passed", result
    assert result["cases"][-1]["observations"]["reconcile_calls"] == 1
