"""OpenAPI JSON writes share original HTTP Action and effect recovery."""

import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError
from relf_agent.schema_validation import is_valid

from .http_write_fixture import effects, write_endpoint
from .test_http_write_recovery import approve
from .test_openapi_http_tools import FILTER, filter_parameter

ROUTE = "/records/{ticket}"
INPUT = {"value": 7, "ticket": "T-204"}
QUERY_INPUT = {"dryRun": False, "tag": ["a+b", "c&d"]}
QUERY_PATH = "/records/T-204?dryRun=false&tag=a%2Bb&tag=c%26d"
FILTER_PATH = "/records/T-204?filter%5Bactive%5D=true&filter%5Bstate%5D=ready%20%26%20closed%5B%5D"
BODY = {
    "type": "object",
    "properties": {"value": {"type": "integer"}, "effect_key": {"type": "string"}},
    "required": ["value", "effect_key"],
    "additionalProperties": False,
}


def config(url="https://trusted.example", *, method="patch", status=201, effect="idempotent_write"):
    response = {"description": "Written"}
    if status != 204:
        response["content"] = {"application/json": {"schema": BODY}}
    return {
        "base_url": url,
        "version": "write-v1",
        "operations": {
            "write": {
                "effect": effect,
                "path_inputs": ["ticket"],
                "effect_key_argument": "effect_key",
            }
        },
        "document": {
            "openapi": "3.1.1",
            "info": {"title": "Records", "version": "1"},
            "paths": {
                ROUTE: {
                    "parameters": [
                        {
                            "in": "path",
                            "name": "ticket",
                            "required": True,
                            "schema": {"type": "string"},
                        }
                    ],
                    method: {
                        "operationId": "write",
                        "requestBody": {"$ref": "#/components/requestBodies/Write"},
                        "responses": {str(status): response},
                    },
                }
            },
            "components": {
                "requestBodies": {
                    "Write": {"required": True, "content": {"application/json": {"schema": BODY}}}
                }
            },
        },
    }


def with_query(options, method):
    item = options["document"]["paths"][ROUTE]
    item["parameters"].append({"in": "query", "name": "dryRun", "schema": {"type": "string"}})
    item[method].setdefault("parameters", []).extend(
        [
            {"in": "query", "name": "dryRun", "required": True, "schema": {"type": "boolean"}},
            {
                "in": "query",
                "name": "tag",
                "schema": {"type": "array", "items": {"type": "string"}},
            },
        ]
    )
    return options


def tool_component(url, *, effect="idempotent_write"):
    return {"adapter": "openapi-http", "config": config(url, effect=effect)}


def header_config(url="https://trusted.example", *, wire_format="structured"):
    options = config(url, method="post")
    choice = options["operations"]["write"]
    choice.pop("effect_key_argument")
    choice["effect_key_header"] = {"name": "Idempotency-Key", "format": wire_format}
    document = options["document"]
    document["components"]["requestBodies"]["Write"]["content"]["application/json"]["schema"] = {
        "type": "object",
        "properties": {"value": {"type": "integer"}},
        "required": ["value"],
    }
    document["components"]["parameters"] = {
        "WriteKey": {
            "in": "header",
            "name": "idempotency-key",
            "required": True,
            "schema": {"type": "string"},
        }
    }
    document["paths"][ROUTE]["post"]["parameters"] = [{"$ref": "#/components/parameters/WriteKey"}]
    return options


def delete_config(url="https://trusted.example", *, effect="idempotent_write", status=204):
    options = with_query(config(url, method="delete", status=status, effect=effect), "delete")
    operation = options["document"]["paths"][ROUTE]["delete"]
    operation.pop("requestBody")
    if status != 204:
        operation["responses"][str(status)]["content"]["application/json"]["schema"] = {
            "type": "object",
            "properties": {"deleted": {"type": "string"}},
            "required": ["deleted"],
            "additionalProperties": False,
        }
    choice = options["operations"]["write"]
    choice.pop("effect_key_argument")
    if effect == "idempotent_write":
        choice["effect_key_header"] = {"name": "Idempotency-Key", "format": "structured"}
        operation["parameters"].append(
            {"in": "header", "name": "Idempotency-Key", "schema": {"type": "string"}}
        )
    return options


def flow():
    return r.GraphWorkflowSpec(
        "record-write", [r.GraphNode("write", tool="write")], output=r.ValueRef("write")
    )


@pytest.mark.parametrize("status", [200, 204])
def test_bodyless_delete_compiles_explicit_effect_path_query_and_response(status):
    (tool,) = r.compile_openapi_http(**delete_config(status=status))["tools"]
    assert tool["method"] == "DELETE"
    assert tool["url"] == "https://trusted.example/records/{ticket}"
    assert tool["query_parameters"] == {"dryRun": "dryRun", "tag": "tag"}
    assert tool["effect_key_header"]["argument"] == tool["policy"]["effect_key_argument"]
    assert tool["policy"]["effect"] == "idempotent_write"
    assert tool["policy"]["requires_approval"] is True
    assert tool["success_statuses"] == [status]
    assert tool.get("allow_empty_204", False) is (status == 204)
    schema = tool["descriptor"]["input_schema"]
    assert set(schema["properties"]) == {"ticket", "dryRun", "tag", "_relf_effect_key"}


@pytest.mark.parametrize("defect", ["body", "read-only", "missing-key", "query-key", "202", "201"])
def test_delete_rejects_ambiguous_request_or_effect(defect):
    options = delete_config()
    operation = options["document"]["paths"][ROUTE]["delete"]
    choice = options["operations"]["write"]
    if defect == "body":
        operation["requestBody"] = {}
    elif defect == "read-only":
        choice["effect"] = "read_only"
    elif defect in {"missing-key", "query-key"}:
        choice.pop("effect_key_header")
        operation["parameters"].pop()
        if defect == "query-key":
            choice["effect_key_argument"] = "tag"
    else:
        operation["responses"][defect] = operation["responses"].pop("204")
    with pytest.raises(ValidationError):
        r.compile_openapi_http(**options)


@pytest.mark.parametrize("defect", ["read-only", "unbound-key", "body-argument", "unpinned"])
def test_manual_delete_declaration_has_the_same_preflight_guards(defect):
    config = r.compile_openapi_http(**delete_config())
    (tool,) = config["tools"]
    if defect == "read-only":
        tool["policy"]["effect"] = "read_only"
    elif defect == "unbound-key":
        tool.pop("effect_key_header")
        tool["policy"]["effect_key_argument"] = "ticket"
        tool["descriptor"]["input_schema"]["properties"].pop("_relf_effect_key")
        tool["descriptor"]["input_schema"]["required"].remove("_relf_effect_key")
    elif defect == "body-argument":
        tool["descriptor"]["input_schema"]["properties"]["extra"] = {"type": "string"}
    else:
        tool.pop("success_statuses")
    with pytest.raises(ValidationError):
        r.ComponentRegistry().prepare("tools", {"adapter": "http-json", "config": config})


@pytest.mark.parametrize(
    "status,effect",
    [(200, "idempotent_write"), (204, "idempotent_write"), (204, "unqueryable_write")],
)
def test_local_delete_uses_approved_bodyless_request_and_original_effect(tmp_path, status, effect):
    arguments = {"ticket": "T-204", **QUERY_INPUT}
    resource = "/records/T-204"
    idempotent = effect == "idempotent_write"
    effect_header = "Idempotency-Key" if idempotent else None
    with write_endpoint(
        tmp_path,
        lost_path=QUERY_PATH,
        success_status=status,
        effect_header=effect_header,
        delete_resource=resource,
    ) as (url, calls, _, _, _):
        component = {
            "adapter": "openapi-http",
            "config": delete_config(url, effect=effect, status=status),
        }
        profile = r.RuntimeProfile("local-delete", "1", {}, {"tools": component})
        database = tmp_path / "delete.sqlite"

        async def run():
            async with await r.RuntimeBuilder().abuild(profile, database) as runtime:
                schema = runtime.tools.get("write").spec.input_schema
                assert is_valid(arguments, schema)
                assert not is_valid({**arguments, "_relf_effect_key": "override"}, schema)
                handle = runtime.submit(flow(), arguments, command_id="delete")
                waiting = await runtime.drive(handle.run_id)
                assert waiting.state == "waiting_approval" and not calls
                (pending,) = waiting.pending
                assert pending["arguments"] == arguments
                receipt = approve(runtime, handle, pending)
                assert (await runtime.drive(handle.run_id)).state == "waiting_reconciliation"
            async with await r.RuntimeBuilder().abuild(profile, database) as runtime:
                assert runtime.submit(flow(), arguments, command_id="delete") == handle
                assert approve(runtime, handle, pending) == receipt
                snapshot = await runtime.drive(handle.run_id)
                ((key, response),) = effects(tmp_path)
                if idempotent:
                    assert (snapshot.state, snapshot.result) == ("succeeded", response)
                    assert [call["headers"]["idempotency-key"] for call in calls] == [
                        json.dumps(key)
                    ] * 2
                else:
                    assert snapshot.state == "waiting_reconciliation" and len(calls) == 1
                    proof = runtime.reconcile(
                        handle.run_id, pending["action_id"], response, command_id="confirm"
                    )
                    assert (
                        runtime.reconcile(
                            handle.run_id, pending["action_id"], response, command_id="confirm"
                        )
                        == proof
                    )
                    finished = await runtime.drive(handle.run_id)
                    assert (finished.state, finished.result) == ("succeeded", response)
                    assert len(calls) == 1
                assert response == (None if status == 204 else {"deleted": resource})

        asyncio.run(asyncio.wait_for(run(), 25))
        for call in calls:
            assert (call["method"], call["path"], call["body"]) == ("DELETE", QUERY_PATH, b"")
            assert "content-type" not in {header.lower() for header in call["headers"]}


@pytest.mark.parametrize("method,status", [("post", 201), ("put", 200), ("patch", 204)])
def test_selected_write_imports_body_effect_and_success_status(method, status):
    (tool,) = r.compile_openapi_http(**config(method=method, status=status))["tools"]
    assert tool["method"] == method.upper()
    assert tool["url"] == "https://trusted.example/records/{ticket}"
    assert tool["path_parameters"] == {"ticket": "ticket"}
    assert "query_parameters" not in tool
    assert tool["policy"] == {
        "version": "write-v1",
        "effect": "idempotent_write",
        "effect_key_argument": "effect_key",
        "requires_approval": True,
    }
    assert tool["success_statuses"] == [status]
    assert tool.get("allow_empty_204", False) is (status == 204)
    schema = tool["descriptor"]["input_schema"]
    assert is_valid({**INPUT, "effect_key": "one"}, schema)
    assert not is_valid({"value": 7, "effect_key": "one"}, schema)
    assert not is_valid({**INPUT, "ticket": "../x", "effect_key": "one"}, schema)
    assert tool["descriptor"]["output_schema"] == ({"type": "null"} if status == 204 else BODY)


@pytest.mark.parametrize("method", ["post", "put", "patch"])
def test_selected_write_compiles_required_and_optional_queries(method):
    (tool,) = r.compile_openapi_http(**with_query(config(method=method), method))["tools"]
    assert tool["query_parameters"] == {"dryRun": "dryRun", "tag": "tag"}
    arguments = {**INPUT, "effect_key": "key", "dryRun": False}
    schema = tool["descriptor"]["input_schema"]
    assert is_valid(arguments, schema)
    assert is_valid({**arguments, "tag": ["one"]}, schema)
    assert not is_valid({**arguments, "tag": []}, schema)
    assert not is_valid({**arguments, "dryRun": "false"}, schema)
    assert not is_valid({**INPUT, "effect_key": "key"}, schema)


@pytest.mark.parametrize("name", ["value", "effect_key", "ticket", "_relf_effect_key"])
def test_write_query_rejects_overlapping_argument_roles(name):
    options = header_config() if name == "_relf_effect_key" else config()
    method = "post" if name == "_relf_effect_key" else "patch"
    operation = options["document"]["paths"][ROUTE][method]
    operation.setdefault("parameters", []).append(
        {"in": "query", "name": name, "schema": {"type": "string"}}
    )
    with pytest.raises(ValidationError, match="distinct"):
        r.compile_openapi_http(**options)


def test_manual_http_query_cannot_replace_the_body_idempotency_key():
    config_entry = r.compile_openapi_http(**config())
    config_entry["tools"][0]["query_parameters"] = {"effect_key": "effect_key"}
    with pytest.raises(ValidationError, match="idempotent.*query"):
        r.ComponentRegistry().prepare("tools", {"adapter": "http-json", "config": config_entry})


def test_json_upsert_statuses_share_one_output_schema():
    options = config()
    responses = options["document"]["paths"][ROUTE]["patch"]["responses"]
    responses["200"] = responses["201"]
    (tool,) = r.compile_openapi_http(**options)["tools"]
    assert tool["success_statuses"] == [200, 201]
    assert tool["descriptor"]["output_schema"] == BODY
    responses["201"] = {"content": {"application/json": {"schema": {"type": "string"}}}}
    with pytest.raises(ValidationError, match="share one schema"):
        r.compile_openapi_http(**options)


@pytest.mark.parametrize(
    "defect",
    [
        "missing-key",
        "get-effect",
        "queryable-effect",
        "key-in-path",
        "unsupported-query-style",
        "asynchronous",
        "unknown-status",
        "mixed-response",
        "unknown-root-rule",
        "body-conflicts-with-path",
        "read-only-field",
    ],
)
def test_incompatible_write_declarations_fail_before_allocating_a_source(defect):
    from copy import deepcopy

    options = deepcopy(config())
    selected = options["operations"]["write"]
    operation = options["document"]["paths"][ROUTE]["patch"]
    body = options["document"]["components"]["requestBodies"]["Write"]["content"][
        "application/json"
    ]["schema"]
    if defect == "missing-key":
        selected.pop("effect_key_argument")
    elif defect == "get-effect":
        selected["effect"] = "read_only"
    elif defect == "queryable-effect":
        selected["effect"] = "queryable_write"
    elif defect == "key-in-path":
        selected["effect_key_argument"] = "ticket"
    elif defect == "unsupported-query-style":
        operation["parameters"] = [
            {"in": "query", "name": "q", "style": "deepObject", "schema": {"type": "string"}}
        ]
    elif defect == "asynchronous":
        operation["responses"]["202"] = operation["responses"].pop("201")
    elif defect == "unknown-status":
        operation["responses"]["2XX"] = operation["responses"].pop("201")
    elif defect == "mixed-response":
        operation["responses"]["204"] = {"description": "No content"}
    elif defect == "unknown-root-rule":
        body["minProperties"] = 1
    elif defect == "read-only-field":
        body["properties"]["value"] = {"type": "integer", "readOnly": True}
    else:
        body["properties"]["ticket"] = {"type": "string"}
    with pytest.raises(ValidationError):
        r.compile_openapi_http(**options)


@pytest.mark.parametrize("effect", ["idempotent_write", "unqueryable_write"])
@pytest.mark.parametrize("deep_object", [False, True], ids=["body", "deep-object"])
def test_local_imported_write_recovers_original_body_and_key_after_lost_response(
    tmp_path, effect, deep_object
):
    expected_path = "/records/T-204"
    arguments = dict(INPUT)
    if deep_object:
        expected_path = FILTER_PATH
        arguments["filter"] = FILTER
    with write_endpoint(tmp_path, lost_path=expected_path, success_status=201) as (
        url,
        calls,
        _,
        _,
        _,
    ):
        component = tool_component(url, effect=effect)
        if deep_object:
            component["config"]["document"]["paths"][ROUTE]["patch"]["parameters"] = [
                filter_parameter()
            ]
        selected = r.RuntimeProfile("local-write", "1", {}, {"tools": component})
        database = tmp_path / "runs.sqlite"

        async def run():
            async with await r.RuntimeBuilder().abuild(selected, database) as runtime:
                schema = runtime.tools.get("write").spec.input_schema
                assert is_valid(arguments, schema)
                assert not is_valid({**arguments, "effect_key": "forged"}, schema)
                handle = runtime.submit(flow(), arguments, command_id="write", budget=3)
                waiting = await runtime.drive(handle.run_id)
                assert waiting.state == "waiting_approval" and not calls
                (pending,) = waiting.pending
                assert pending["arguments"] == arguments
                receipt = approve(runtime, handle, pending)
                failed = await runtime.drive(handle.run_id)
                assert failed.state == "waiting_reconciliation"
                assert len(calls) == len(effects(tmp_path)) == 1
            async with await r.RuntimeBuilder().abuild(selected, database) as runtime:
                assert runtime.submit(flow(), arguments, command_id="write", budget=3) == handle
                assert approve(runtime, handle, pending) == receipt
                result = await runtime.drive(handle.run_id)
                if effect == "idempotent_write":
                    assert result.state == "succeeded" and result.result["value"] == 7, result
                    assert len(calls) == 2 and calls[0]["body"] == calls[1]["body"]
                else:
                    assert result.state == "waiting_reconciliation" and len(calls) == 1
                assert len(effects(tmp_path)) == 1

        asyncio.run(asyncio.wait_for(run(), 25))
        for request in calls:
            assert request["path"] == expected_path
            body = json.loads(request["body"])
            assert body == {"value": 7, "effect_key": effects(tmp_path)[0][0]}


def test_selected_header_write_uses_internal_effect_binding():
    (tool,) = r.compile_openapi_http(**header_config())["tools"]
    assert tool["effect_key_header"] == {
        "name": "idempotency-key",
        "argument": "_relf_effect_key",
        "format": "structured",
    }
    assert tool["policy"]["effect_key_argument"] == "_relf_effect_key"
    assert tool["policy"]["requires_approval"] is True


def test_manual_http_preflight_refuses_a_header_detached_from_the_policy_key():
    config = r.compile_openapi_http(**header_config())
    config["tools"][0]["policy"]["effect_key_argument"] = "ticket"
    with pytest.raises(ValidationError, match="effect header requires the same reserved"):
        r.ComponentRegistry().prepare("tools", {"adapter": "http-json", "config": config})


@pytest.mark.parametrize("wire_format", ["raw", "structured"])
@pytest.mark.parametrize("with_query_parameters", [False, True])
def test_header_write_reuses_approved_key_after_transport_loss(
    tmp_path, wire_format, with_query_parameters
):
    input_value = {**INPUT, **QUERY_INPUT} if with_query_parameters else INPUT
    expected_path = QUERY_PATH if with_query_parameters else "/records/T-204"
    with write_endpoint(
        tmp_path, lost_path=expected_path, success_status=201, effect_header="Idempotency-Key"
    ) as (url, calls, _, _, _):
        options = header_config(url, wire_format=wire_format)
        if with_query_parameters:
            with_query(options, "post")
        component = {"adapter": "openapi-http", "config": options}
        profile = r.RuntimeProfile("header-write", "1", {}, {"tools": component})
        database = tmp_path / "runs.sqlite"

        async def run():
            async with await r.RuntimeBuilder().abuild(profile, database) as runtime:
                schema = runtime.tools.get("write").spec.input_schema
                assert is_valid(input_value, schema)
                for name in ("_relf_effect_key", "Idempotency-Key"):
                    assert not is_valid({**input_value, name: "caller-override"}, schema)
                handle = runtime.submit(flow(), input_value, command_id="write", budget=3)
                waiting = await runtime.drive(handle.run_id)
                assert waiting.state == "waiting_approval" and not calls
                (pending,) = waiting.pending
                assert pending["arguments"] == input_value
                receipt = approve(runtime, handle, pending)
                unknown = await runtime.drive(handle.run_id)
                assert unknown.state == "waiting_reconciliation"
            async with await r.RuntimeBuilder().abuild(profile, database) as runtime:
                assert approve(runtime, handle, pending) == receipt
                done = await runtime.drive(handle.run_id)
                ((key, result),) = effects(tmp_path)
                assert done.state == "succeeded" and done.result == result
                assert [call["path"] for call in calls] == [expected_path] * 2
                assert [json.loads(call["body"]) for call in calls] == [{"value": 7}] * 2
                header_values = [
                    next(
                        value
                        for name, value in call["headers"].items()
                        if name.lower() == "idempotency-key"
                    )
                    for call in calls
                ]
                assert (
                    header_values == [json.dumps(key) if wire_format == "structured" else key] * 2
                )

        asyncio.run(asyncio.wait_for(run(), 25))


@pytest.mark.parametrize(
    "defect",
    [
        "missing",
        "target-conflict",
        "secret-header",
        "bad-format",
        "body-key",
        "virtual-body-field",
        "schema-format",
        "style",
        "extra-header",
        "duplicate-header",
    ],
)
def test_invalid_effect_header_fails_at_profile_preflight(defect):
    options = header_config()
    doc = options["document"]
    choice = options["operations"]["write"]
    header = doc["components"]["parameters"]["WriteKey"]
    operation = doc["paths"][ROUTE]["post"]
    if defect == "missing":
        operation.pop("parameters")
    elif defect == "target-conflict":
        options["headers"] = {"IDEMPOTENCY-KEY": "static"}
    elif defect == "secret-header":
        header["name"] = choice["effect_key_header"]["name"] = "Authorization"
    elif defect == "bad-format":
        choice["effect_key_header"]["format"] = "arbitrary"
    elif defect == "body-key":
        choice["effect_key_argument"] = "value"
    elif defect == "virtual-body-field":
        body = doc["components"]["requestBodies"]["Write"]["content"]["application/json"]["schema"]
        body["properties"]["_relf_effect_key"] = {"type": "string"}
    elif defect == "schema-format":
        header["schema"]["format"] = "uuid"
    elif defect == "style":
        header["style"] = "form"
    elif defect == "extra-header":
        operation["parameters"].append({**header, "name": "X-Another"})
    else:
        operation["parameters"].append({**header, "name": "IDEMPOTENCY-KEY"})
    with pytest.raises(ValidationError, match="(header|effect key)"):
        r.compile_openapi_http(**options)


def test_unexpected_accepted_status_does_not_confirm_write(tmp_path):
    with write_endpoint(tmp_path, success_status=202) as (url, calls, _, _, _):
        selected = r.RuntimeProfile(
            "sealed-write", "1", {}, {"tools": tool_component(url, effect="unqueryable_write")}
        )

        async def run():
            async with await r.RuntimeBuilder().abuild(
                selected, tmp_path / "runs.sqlite"
            ) as runtime:
                handle = runtime.submit(flow(), INPUT, command_id="write")
                waiting = await runtime.drive(handle.run_id)
                (pending,) = waiting.pending
                approve(runtime, handle, pending)
                result = await runtime.drive(handle.run_id)
                assert result.state == "waiting_reconciliation"
                assert len(calls) == len(effects(tmp_path)) == 1
                assert len((await runtime.drive(handle.run_id)).pending) == len(result.pending)
                assert len(calls) == 1

        asyncio.run(asyncio.wait_for(run(), 20))


def test_imported_empty_success_publishes_null(tmp_path):
    with write_endpoint(tmp_path) as (url, calls, _, _, _):
        options = config(url, status=204, method="put")
        options["operations"]["write"].pop("path_inputs")
        paths = options["document"]["paths"]
        paths["/empty"] = paths.pop(ROUTE)
        paths["/empty"].pop("parameters")
        selected = r.RuntimeProfile(
            "empty-write", "1", {}, {"tools": {"adapter": "openapi-http", "config": options}}
        )

        async def run():
            async with await r.RuntimeBuilder().abuild(
                selected, tmp_path / "runs.sqlite"
            ) as runtime:
                handle = runtime.submit(flow(), {"value": 7}, command_id="write")
                (pending,) = (await runtime.drive(handle.run_id)).pending
                approve(runtime, handle, pending)
                result = await runtime.drive(handle.run_id)
                assert (result.state, result.result) == ("succeeded", None), result
                assert len(calls) == len(effects(tmp_path)) == 1

        asyncio.run(asyncio.wait_for(run(), 20))


@pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires actual Temporal and PostgreSQL",
)
@pytest.mark.parametrize(
    "effect_header, with_query_parameters, deep_object, delete",
    [
        pytest.param(None, False, False, False, id="body"),
        pytest.param("Idempotency-Key", False, False, False, id="header"),
        pytest.param(None, True, False, False, id="body-query"),
        pytest.param("Idempotency-Key", True, False, False, id="header-query"),
        pytest.param(None, False, True, False, id="body-deep-object"),
        pytest.param("Idempotency-Key", False, True, False, id="header-deep-object"),
        pytest.param("Idempotency-Key", True, False, True, id="bodyless-delete"),
    ],
)
def test_temporal_reconciles_original_openapi_action_after_worker_replacement(
    tmp_path, effect_header, with_query_parameters, deep_object, delete
):
    import psycopg
    from temporalio.api.taskqueue.v1 import TaskQueue
    from temporalio.api.workflowservice.v1 import DescribeTaskQueueRequest
    from temporalio.client import Client

    input_value = {**INPUT, **QUERY_INPUT} if with_query_parameters else INPUT
    expected_path = QUERY_PATH if with_query_parameters else "/records/T-204"
    if delete:
        input_value = {"ticket": "T-204", **QUERY_INPUT}
    if deep_object:
        input_value = {**INPUT, "filter": FILTER}
        expected_path = FILTER_PATH
    queue = "openapi-write-" + uuid.uuid4().hex
    scope = r.Scope("openapi-write", queue)

    with write_endpoint(
        tmp_path,
        lost_path=expected_path,
        success_status=204 if delete else 201,
        effect_header=effect_header,
        delete_resource="/records/T-204" if delete else None,
    ) as (
        url,
        calls,
        _,
        _,
        _,
    ):
        options = header_config(url) if effect_header else config(url)
        method = "post" if effect_header else "patch"
        if delete:
            options = delete_config(url)
        elif with_query_parameters:
            with_query(options, method)
        if deep_object:
            options["document"]["paths"][ROUTE][method].setdefault("parameters", []).append(
                filter_parameter()
            )
        selected = r.TemporalProfile(
            "temporal-write",
            "1",
            {},
            {
                "tools": {"adapter": "openapi-http", "config": options},
                "effect_journal": {
                    "adapter": "postgres",
                    "config": {
                        "dsn_env": "RALF_TEST_POSTGRES_DSN",
                        "backend_id": "openapi-write-proof",
                        "initialize": True,
                    },
                },
            },
            execution={"enable_workflow_tools": True},
        )

        @asynccontextmanager
        async def host(client):
            assembly = await r.TemporalRuntimeBuilder().abuild(selected, scope=scope)
            try:
                identity = f"{queue}-{uuid.uuid4().hex}"
                await assembly.start_worker(client, task_queue=queue, identity=identity)
                request = DescribeTaskQueueRequest(
                    namespace=client.namespace, task_queue=TaskQueue(name=queue)
                )
                async with asyncio.timeout(10):
                    while True:
                        readiness = await client.workflow_service.describe_task_queue(request)
                        if any(poller.identity == identity for poller in readiness.pollers):
                            break
                        await asyncio.sleep(0.05)
                engine = assembly.create_engine(client, task_queue=queue)
                async with r.Runtime.from_temporal(engine) as runtime:
                    yield runtime
            finally:
                await assembly.aclose()

        async def run():
            client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            async with host(client) as runtime:
                parent = await runtime.submit(flow(), input_value, command_id="write")
                parent_ref = parent.ref
                (pending,) = (await parent.wait_for_control(wait_timeout=12)).controls
                owner_ref = r.RunRef.from_dict(pending["ref"])
                assert not calls and pending["arguments"] == input_value
            async with host(client) as runtime:
                owner = await runtime.aattach(owner_ref)
                args = (pending["action_id"], pending["digest"])
                receipt = await owner.approve(*args, command_id="review")
                unknown = (await owner.wait(wait_timeout=12)).snapshot
                assert unknown.state == "waiting_reconciliation", unknown
                assert await owner.approve(*args, command_id="review") == receipt
            ((key, body),) = effects(tmp_path)
            action = next(row for row in unknown.actions if row["id"] == args[0])
            assert action["status"] == "outcome_unknown" and action["effect_key"] == key
            async with host(client) as runtime:
                owner = await runtime.aattach(owner_ref)
                parent = await runtime.aattach(parent_ref)
                proof = await owner.reconcile(args[0], body, command_id="confirm")
                assert await owner.reconcile(args[0], body, command_id="confirm") == proof
                done = (await parent.wait(wait_timeout=12, terminal_only=True)).snapshot
                assert done.state == "succeeded" and done.result == body, done
                assert len(calls) == 1
                if delete:
                    assert calls[0]["method"] == "DELETE" and calls[0]["body"] == b""
                    assert "content-type" not in calls[0]["headers"]
                    assert calls[0]["headers"]["idempotency-key"] == json.dumps(key)
                elif effect_header:
                    assert json.loads(calls[0]["body"]) == {"value": 7}
                    assert calls[0]["headers"]["idempotency-key"] == json.dumps(key)
                else:
                    assert json.loads(calls[0]["body"]) == body
                assert calls[0]["path"] == expected_path
                async with await psycopg.AsyncConnection.connect(
                    os.environ["RALF_TEST_POSTGRES_DSN"], autocommit=True
                ) as connection:
                    cursor = await connection.execute(
                        "SELECT state,result FROM ralf_temporal_effects "
                        "WHERE workspace=%s AND principal=%s",
                        (scope.workspace, scope.principal),
                    )
                    (row,) = await cursor.fetchall()
                    assert row[0] == "adopted" and json.loads(row[1]) == body
                for name, ref in (("parent", parent_ref), ("owner", owner_ref)):
                    history = await client.get_workflow_handle(ref.run_id).fetch_history()
                    (tmp_path / f"openapi-write-{name}.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=client.namespace)

        asyncio.run(asyncio.wait_for(run(), 65))
