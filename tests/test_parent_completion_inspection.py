"""Public inspection reads only the original parent verification metadata."""

import asyncio
import json
from dataclasses import asdict

import httpx
import pytest

import relf_agent as r
from relf_agent.a2a import A2AApplication, A2AClient, A2AError, A2ARemoteError
from relf_agent.cli import main
from relf_agent.errors import AuthorizationDenied
from relf_agent.service_audit import ServiceAudit

from .test_executor_parent_verification import selected

PRIVATE = "original-private-order"
TASK = {"quantity": 3, "private": PRIVATE}


def test_public_inspection_connects_to_the_original_verifier_without_payloads(tmp_path, capsys):
    async def exercise():
        spec, options, audit = selected(required_approval=True, limit=5)
        database = tmp_path / "runs.sqlite"
        with r.LocalEngine(r.SQLiteStore(database), **options) as engine:
            receipt = engine.submit(spec, TASK, command_id="submit")
            async with r.Runtime(engine) as runtime:
                parent = runtime.attach(runtime.reference(receipt.run_id))
                before = await parent.parent_completion()
                assert before.policy == "quote" and before.revisions == ()
                assert (await engine.drive(parent.ref.run_id)).state == "waiting_approval"
                observed = await parent.parent_completion()
                (phase,) = observed.revisions
                assert phase.revision == 0 and phase.phase == "child_pending"
                assert phase.gate_decision == "accept" and phase.decision is None
                assert phase.verifier_kind == "executor"
                verifier = runtime.attach(runtime.reference(phase.verifier_run_id))
                assert verifier.ref.release_digest == phase.verifier_release_digest
                assert await verifier.parent_completion() is None
                assert (await parent.parent_completion()) == observed
                assert audit.calls == []
                (pending,) = await parent.pending()
                assert main(["--db", str(database), "inspect", parent.ref.run_id]) == 0
                value = json.loads(capsys.readouterr().out)
                assert value["parent_completion"] == observed.to_dict()
                assert (
                    main(["--db", str(database), "--format", "text", "inspect", parent.ref.run_id])
                    == 0
                )
                preview = capsys.readouterr().out
                assert "Revision 0 · child_pending" in preview
                assert phase.verifier_run_id in preview

                owner = r.RunRef.from_dict(pending["ref"])
                engine.approve(
                    owner.run_id, pending["action_id"], pending["digest"], command_id="approve"
                )
                assert (await engine.drive(parent.ref.run_id)).state == "failed"
                after = await parent.parent_completion()
                (phase,) = after.revisions
                assert phase.phase == "adopted" and phase.decision == "reject"
                (evidence_id,) = phase.evidence_ids
                assert evidence_id.startswith("tool:")
                assert len(audit.calls) == 1
                wire = json.dumps(asdict(after))
                assert PRIVATE not in wire and "Limit exceeded" not in wire
                assert (
                    after.run_id == parent.ref.run_id
                    and after.state_revision > observed.state_revision
                )

    asyncio.run(exercise())


def test_http_parent_completion_is_optional_scoped_and_metadata_only(tmp_path):
    async def exercise():
        spec, options, audit = selected(limit=5)
        with r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **options) as engine:
            receipt = engine.submit(spec, TASK, command_id="submit")
            assert (await engine.drive(receipt.run_id)).state == "failed"
            inbox = r.SQLiteInbox(tmp_path / "inbox.sqlite")
            service_audit = ServiceAudit()

            async def authenticate(headers):
                if headers.get("authorization") == "Bearer owner":
                    return engine.scope
                if headers.get("authorization") == "Bearer other":
                    return r.Scope("another-scope", "another-owner")
                raise AuthorizationDenied("missing credentials")

            for enabled in (False, True):
                app = A2AApplication(
                    engine_for_scope=lambda scope: engine,
                    spec=spec,
                    inbox=inbox,
                    authenticate=authenticate,
                    url="http://test/rpc",
                    enable_parent_completion=enabled,
                    audit=service_audit,
                )
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as http:
                    client = A2AClient(
                        "http://test/rpc", client=http, headers={"Authorization": "Bearer owner"}
                    )
                    card = await client.discover()
                    assert (
                        any(
                            e["uri"] == "urn:ralf:a2a:parent-completion:v1"
                            for e in card["capabilities"]["extensions"]
                        )
                        is enabled
                    )
                    if enabled:
                        value = await client.get_parent_completion(receipt.run_id)
                        assert value == engine.parent_completion(receipt.run_id)
                        assert PRIVATE not in json.dumps(value.to_dict())
                        assert "Limit exceeded" not in json.dumps(value.to_dict())
                    else:
                        with pytest.raises(A2ARemoteError) as unsupported:
                            await client.get_parent_completion(receipt.run_id)
                        assert unsupported.value.rpc_code == -32601
                    await client.aclose()
                    if enabled:
                        response = await http.post(
                            "http://test/rpc",
                            headers={"Authorization": "Bearer other"},
                            json={
                                "jsonrpc": "2.0",
                                "id": 1,
                                "method": "tasks/parentCompletion",
                                "params": {"id": receipt.run_id},
                            },
                        )
                        assert response.status_code == 401
                        assert receipt.run_id not in response.text
            records = service_audit.sink.records
            assert [
                (item.operation, item.outcome) for item in records if item.outcome != "rpc_error"
            ] == [
                ("tasks/parentCompletion", "rpc_ok"),
                ("tasks/parentCompletion", "unauthorized"),
            ]
            assert receipt.run_id not in json.dumps([asdict(record) for record in records])
            inbox.close()
            assert len(audit.calls) == 1

    asyncio.run(exercise())


def test_client_rejects_a_foreign_parent_completion_observation():
    async def exercise():
        raw = r.ParentCompletionInspection("foreign", 0, "check", ()).to_dict()

        def reply(request):
            body = json.loads(request.content)
            assert body["method"] == "tasks/parentCompletion"
            return httpx.Response(
                200,
                json={
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": {"taskId": "original", "inspection": raw},
                },
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as http:
            client = A2AClient("http://test/rpc", client=http)
            with pytest.raises(A2AError, match="invalid parent completion"):
                await client.get_parent_completion("original")
            await client.aclose()

    asyncio.run(exercise())
