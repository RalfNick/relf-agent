"""OpenAPI declarations lower to the existing managed HTTP tool contract."""

import asyncio
import copy
import json
import os
import uuid
from contextlib import asynccontextmanager
from urllib.parse import parse_qsl, urlsplit

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ValidationError
from relf_agent.schema_validation import is_valid

from .test_http_get_tools import endpoint

ROUTE = "/teams/{team}/lookup"
ARGUMENTS = {"q": "工单 a/b", "tag": ["ready", "a&b"]}
DYNAMIC_ROUTE = "/teams/{team}/lookup/{ticket}"
FILTER = {"active": True, "state": "ready & closed[]"}
FILTER_PAIRS = [("filter[active]", "true"), ("filter[state]", FILTER["state"])]


def filter_parameter():
    return {
        "name": "filter",
        "in": "query",
        "style": "deepObject",
        "explode": True,
        "schema": {
            "type": "object",
            "properties": {"active": {"type": "boolean"}, "state": {"type": "string"}},
            "required": ["state"],
        },
    }


def config(url="https://trusted.example/v1"):
    parameter = {
        "name": "team",
        "in": "path",
        "required": True,
        "schema": {"type": "string", "enum": ["sales", "support"]},
    }
    return {
        "base_url": url,
        "version": "fixture-v1",
        "prefix": "api_",
        "operations": {"lookup": {"effect": "read_only", "path_arguments": {"team": "support"}}},
        "document": {
            "openapi": "3.0.4",
            "info": {"title": "Lookup", "version": "1"},
            "servers": [{"url": "https://untrusted.example"}],
            "paths": {
                ROUTE: {
                    "parameters": [
                        {"$ref": "#/components/parameters/Team"},
                        {"name": "q", "in": "query", "schema": {"type": "string"}},
                    ],
                    "get": {
                        "operationId": "lookup",
                        "summary": "Find a team item",
                        "parameters": [
                            {
                                "name": "q",
                                "in": "query",
                                "required": True,
                                "schema": {"type": "string", "minLength": 1},
                            },
                            {
                                "name": "tag",
                                "in": "query",
                                "schema": {"type": "array", "items": {"type": "string"}},
                            },
                        ],
                        "responses": {"200": {"$ref": "#/components/responses/Result"}},
                    },
                    "post": {"operationId": "write"},
                },
                "/unselected": {
                    "get": {"operationId": "ignored", "parameters": [{"$ref": "https://invalid/"}]}
                },
            },
            "components": {
                "parameters": {"Team": parameter},
                "responses": {
                    "Result": {
                        "description": "Matching query",
                        "content": {
                            "application/json": {"schema": {"$ref": "#/components/schemas/Result"}}
                        },
                    }
                },
                "schemas": {
                    "Result": {
                        "type": "object",
                        "required": ["query"],
                        "properties": {
                            "query": {
                                "type": "array",
                                "items": {"$ref": "#/components/schemas/Pair"},
                            }
                        },
                    },
                    "Pair": {
                        "type": "array",
                        "items": {"type": "string"},
                        "minItems": 2,
                        "maxItems": 2,
                    },
                },
            },
        },
    }


def compile_config(options):
    return r.compile_openapi_http(**options)


def dynamic_config(url="https://trusted.example/v1", *, schema=None):
    options = config(url)
    paths = options["document"]["paths"]
    item = paths[DYNAMIC_ROUTE] = paths.pop(ROUTE)
    item["parameters"].append(
        {
            "in": "path",
            "name": "ticket",
            "required": True,
            "schema": {"type": "string", "pattern": "^T-"} if schema is None else schema,
        }
    )
    options["operations"]["lookup"]["path_inputs"] = ["ticket"]
    return options


@pytest.mark.parametrize(
    "value,schema", [("T-204", {"type": "string", "pattern": "^T-"}), (204, {"type": "integer"})]
)
def test_import_can_freeze_one_path_segment_and_expose_another(value, schema):
    options = dynamic_config(schema=schema)
    (tool,) = compile_config(options)["tools"]
    assert tool["url"] == "https://trusted.example/v1/teams/support/lookup/{ticket}"
    assert tool["path_parameters"] == {"ticket": "ticket"}
    assert tool["query_parameters"] == {"q": "q", "tag": "tag"}
    input_schema = tool["descriptor"]["input_schema"]
    assert is_valid({**ARGUMENTS, "ticket": value}, input_schema)
    assert not is_valid(ARGUMENTS, input_schema)
    assert not is_valid({**ARGUMENTS, "ticket": value, "team": "sales"}, input_schema)
    for unsafe in ("T-../x", "T-%2f", "T-x?", "T-x#y", "T-y\n", "T-" + "x" * 127):
        assert not is_valid({**ARGUMENTS, "ticket": unsafe}, input_schema)
    if schema["type"] == "string":
        assert not is_valid({**ARGUMENTS, "ticket": "other"}, input_schema)


@pytest.mark.parametrize("defect", ["overlap", "same-query-name", "duplicate-slot", "unknown-name"])
def test_import_rejects_ambiguous_exposed_path_inputs(defect):
    options = dynamic_config()
    selected = options["operations"]["lookup"]
    if defect == "overlap":
        selected["path_arguments"]["ticket"] = "T-204"
    elif defect == "same-query-name":
        options["document"]["paths"][DYNAMIC_ROUTE]["get"]["parameters"].append(
            {"in": "query", "name": "ticket", "schema": {"type": "string"}}
        )
    elif defect == "duplicate-slot":
        selected["path_inputs"].append("ticket")
    else:
        selected["path_inputs"] = ["other"]
    with pytest.raises(ValidationError):
        compile_config(options)


@pytest.mark.parametrize("version", ["3.0.4", "3.1.1"])
def test_compiler_preserves_query_constraints_and_pins_host_and_approval(version):
    options = config()
    options["document"]["openapi"] = version
    original = copy.deepcopy(options)
    (tool,) = compile_config(options)["tools"]
    assert options == original
    assert tool["url"] == "https://trusted.example/v1/teams/support/lookup"
    assert tool["method"] == "GET" and tool["query_parameters"] == {"q": "q", "tag": "tag"}
    assert tool["prefix"] == "api_"
    assert tool["policy"] == {
        "effect": "read_only",
        "version": "fixture-v1",
        "requires_approval": True,
    }
    descriptor = tool["descriptor"]
    assert descriptor["name"] == "lookup" and descriptor["description"] == "Find a team item"
    assert descriptor["input_schema"] == {
        "type": "object",
        "required": ["q"],
        "additionalProperties": False,
        "properties": {
            "q": {"type": "string", "minLength": 1},
            "tag": {"type": "array", "items": {"type": "string"}, "minItems": 1},
        },
    }
    pair = descriptor["output_schema"]["properties"]["query"]["items"]
    assert pair == original["document"]["components"]["schemas"]["Pair"]


@pytest.mark.parametrize("version", ["3.0.4", "3.1.1"])
def test_imports_explicit_flat_deep_object_filter(version):
    options = config()
    options["document"]["openapi"] = version
    parameters = options["document"]["paths"][ROUTE]["get"]["parameters"]
    parameters.append(filter_parameter())
    before = copy.deepcopy(options)
    (tool,) = compile_config(options)["tools"]
    assert options == before
    assert tool["query_parameters"] == {
        "filter": {"name": "filter", "style": "deepObject"},
        "q": "q",
        "tag": "tag",
    }
    schema = tool["descriptor"]["input_schema"]
    assert is_valid(ARGUMENTS, schema)
    assert is_valid({**ARGUMENTS, "filter": FILTER}, schema)
    for rejected in (
        {},
        {"active": True},
        {"state": "ready", "extra": 0},
        {"state": ["ready"]},
        {"state": None},
    ):
        assert not is_valid({**ARGUMENTS, "filter": rejected}, schema)


@pytest.mark.parametrize("defect", ["nested", "open", "pattern", "brackets", "collision", "mode"])
def test_rejects_ambiguous_deep_object_filters_before_assembly(defect):
    options = config()
    parameters = options["document"]["paths"][ROUTE]["get"]["parameters"]
    parameter = filter_parameter()
    schema = parameter["schema"]
    if defect == "nested":
        schema["properties"]["state"] = {"type": "object"}
    elif defect == "open":
        schema["additionalProperties"] = True
    elif defect == "pattern":
        schema["patternProperties"] = {".*": {"type": "integer"}}
    elif defect == "brackets":
        schema["properties"]["state[forced]"] = {"type": "string"}
    elif defect == "collision":
        parameters.append({"name": "filter[other]", "in": "query", "schema": {"type": "string"}})
    else:
        parameter.pop("explode")
    parameters.append(parameter)
    with pytest.raises(ValidationError, match="deepObject"):
        compile_config(options)


def test_repeated_reference_expansion_is_bounded_before_building_tools():
    options = config()
    schemas = options["document"]["components"]["schemas"]
    schemas["Pair"]["description"] = "a" * 210_000
    schemas["Result"]["properties"] = {
        f"pair_{index}": {"$ref": "#/components/schemas/Pair"} for index in range(6)
    }
    with pytest.raises(ValidationError, match="expansion exceeds the byte limit"):
        compile_config(options)


@pytest.mark.parametrize(
    "case",
    [
        "remote",
        "cycle",
        "post",
        "duplicate",
        "unsafe-path",
        "unbound-path",
        "wrong-path-type",
        "query-style",
        "non-json",
        "body",
        "unselected",
        "invalid-host",
        "missing-effect",
    ],
)
def test_unsupported_or_ambiguous_import_is_rejected_before_assembly(case):
    options = config()
    document = options["document"]
    item = document["paths"][ROUTE]
    operation = item["get"]
    if case == "remote":
        item["parameters"][0]["$ref"] = "https://untrusted.example/openapi.json#/team"
    elif case == "cycle":
        document["components"]["schemas"]["Pair"] = {"$ref": "#/components/schemas/Result"}
    elif case == "post":
        options["operations"] = {"write": {}}
    elif case == "duplicate":
        item["post"]["operationId"] = "lookup"
    elif case == "unsafe-path":
        options["operations"]["lookup"]["path_arguments"]["team"] = ".."
        document["components"]["parameters"]["Team"]["schema"] = {"type": "string"}
    elif case == "unbound-path":
        options["operations"]["lookup"].pop("path_arguments")
    elif case == "wrong-path-type":
        options["operations"]["lookup"]["path_arguments"]["team"] = True
    elif case == "query-style":
        operation["parameters"][1]["explode"] = False
    elif case == "non-json":
        document["components"]["responses"]["Result"]["content"] = {"text/plain": {}}
    elif case == "body":
        operation["requestBody"] = {"content": {}}
    elif case == "unselected":
        options["operations"] = {}
    elif case == "invalid-host":
        options["base_url"] = "https://user:secret@trusted.example/"
    elif case == "missing-effect":
        options["operations"]["lookup"].pop("effect")
    with pytest.raises(ValidationError):
        compile_config(options)


def test_bundle_rejects_compiled_name_collisions_before_ownership():
    options = config()
    extra = compile_config(options)
    declaration = {
        "adapter": "bundle",
        "config": {
            "sources": [
                {"adapter": "openapi-http", "config": options},
                {"adapter": "http-json", "config": extra},
            ]
        },
    }
    with pytest.raises(DefinitionMismatch, match="api_lookup"):
        r.ComponentRegistry().prepare("tools", declaration)


@pytest.mark.parametrize("ticket", ["T-204", "T-%2F"])
def test_model_sees_path_input_schema_and_only_valid_ids_can_reach_approval(tmp_path, ticket):
    class Provider:
        identity = {"kind": "path-input-fixture", "version": "1"}

        async def complete(self, messages, tools):
            if any(message["role"] == "tool" for message in messages):
                return r.ModelResponse("Found")
            (tool,) = tools
            offered = tool["function"]
            assert offered["name"] == "api_lookup"
            assert "ticket" in offered["parameters"]["required"]
            return r.ModelResponse(
                tool_calls=(r.ToolCall("api_lookup", {**ARGUMENTS, "ticket": ticket}, "lookup-1"),)
            )

    with endpoint() as (url, requests, _, _, _):
        registry = r.ComponentRegistry()
        registry.register("provider", "fixture", lambda config, context: Provider())
        profile = r.RuntimeProfile(
            "openapi",
            "1",
            {"default": {"adapter": "fixture"}},
            {"tools": {"adapter": "openapi-http", "config": dynamic_config(url)}},
        )

        async def run():
            async with await r.Runtime.afrom_profile(
                profile, tmp_path / "agent.sqlite", builder=r.RuntimeBuilder(registry)
            ) as runtime:
                agent = runtime.create_agent(r.AgentSpec("agent", "Lookup", ("api_lookup",)))
                handle = await agent.submit("Find the ticket", command_id="lookup")
                waiting = (await handle.wait(wait_timeout=10)).snapshot
                assert not requests
                if ticket == "T-204":
                    assert waiting.state == "waiting_approval"
                    (action,) = await handle.pending()
                    assert action["arguments"]["ticket"] == ticket
                    await handle.approve(
                        action["action_id"], action["digest"], command_id="approve"
                    )
                    result = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
                    assert result.state == "succeeded" and result.result == "Found"
                    (request,) = requests
                    assert urlsplit(request["path"]).path == "/teams/support/lookup/T-204"
                else:
                    assert waiting.state == "failed"
                    assert await handle.pending() == [] and not requests

        asyncio.run(asyncio.wait_for(run(), 25))


@pytest.mark.parametrize("backend", ["local", "temporal"])
@pytest.mark.parametrize("path_input", [False, True], ids=["fixed", "path-input"])
@pytest.mark.parametrize("deep_object", [False, True], ids=["form", "deep-object"])
def test_installed_profile_approves_and_reconnects_at_the_original_http_action(
    tmp_path, backend, path_input, deep_object
):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if backend == "temporal" and not address:
        pytest.skip("requires actual Temporal Service")
    queue = "openapi-http-" + uuid.uuid4().hex
    profile_path = tmp_path / "runtime.json"
    flow = r.GraphWorkflowSpec(
        "team-query", [r.GraphNode("lookup", tool="api_lookup")], output=r.ValueRef("lookup")
    )
    arguments = dict(ARGUMENTS)
    if path_input:
        arguments["ticket"] = "T-204"
    if deep_object:
        arguments["filter"] = FILTER
    expected_query = [
        *(FILTER_PAIRS if deep_object else []),
        ("q", ARGUMENTS["q"]),
        ("tag", "ready"),
        ("tag", "a&b"),
    ]

    @asynccontextmanager
    async def host():
        if backend == "local":
            selected = r.load_catalog(profile_path).default
            async with await r.Runtime.afrom_profile(selected, tmp_path / "runs.sqlite") as runtime:
                yield runtime, None
            return
        from temporalio.api.taskqueue.v1 import TaskQueue
        from temporalio.api.workflowservice.v1 import DescribeTaskQueueRequest
        from temporalio.client import Client

        client = await Client.connect(address)
        selected = r.TemporalProfileCatalog.from_file(profile_path).default_profile
        assembly = await r.TemporalRuntimeBuilder().abuild(
            selected, scope=r.Scope("openapi", queue)
        )
        try:
            identity = f"{queue}-{uuid.uuid4().hex}"
            await assembly.start_worker(client, task_queue=queue, identity=identity)
            request = DescribeTaskQueueRequest(
                namespace=client.namespace, task_queue=TaskQueue(name=queue)
            )
            async with asyncio.timeout(10):
                while True:
                    listed = await client.workflow_service.describe_task_queue(request)
                    if any(poller.identity == identity for poller in listed.pollers):
                        break
                    await asyncio.sleep(0.05)
            engine = assembly.create_engine(client, task_queue=queue)
            async with r.Runtime.from_temporal(engine) as runtime:
                yield runtime, client
        finally:
            await assembly.aclose()

    async def run(calls):
        async with host() as (runtime, _):
            handle = await runtime.submit(flow, arguments, command_id="submit")
            ref = handle.ref
            assert (await handle.wait(wait_timeout=10)).snapshot.state == "waiting_approval"
            (pending,) = await handle.pending()
            assert not calls and pending["arguments"] == arguments
        async with host() as (runtime, client):
            handle = await runtime.aattach(ref)
            assert await handle.pending() == [pending]
            owner = await runtime.aattach(r.RunRef.from_dict(pending["ref"]))
            args = (pending["action_id"], pending["digest"])
            approved = await owner.approve(*args, command_id="review")
            result = (await handle.wait(wait_timeout=10, terminal_only=True)).snapshot
            assert result.state == "succeeded", result
            assert await owner.approve(*args, command_id="review") == approved
            assert result.result == {"query": [list(pair) for pair in expected_query]}
            if client is not None:
                assert ref.run_id != owner.ref.run_id
                for name, original in (("parent", ref), ("action", owner.ref)):
                    history = await client.get_workflow_handle(original.run_id).fetch_history()
                    prefix = "openapi-path" if path_input else "openapi-fixed"
                    (tmp_path / f"{prefix}-{name}-history.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=client.namespace)
        (request,) = calls
        assert request["method"] == "GET" and not request["body"]
        location = urlsplit(request["path"])
        assert location.path == (
            "/v1/teams/support/lookup/T-204" if path_input else "/v1/teams/support/lookup"
        )
        assert parse_qsl(location.query) == expected_query
        if deep_object:
            assert "filter%5Bstate%5D=ready%20%26%20closed%5B%5D" in location.query

    with endpoint() as (url, calls, _, _, _):
        selected_config = dynamic_config(url + "/v1") if path_input else config(url + "/v1")
        if deep_object:
            route = DYNAMIC_ROUTE if path_input else ROUTE
            selected_config["document"]["paths"][route]["get"]["parameters"].append(
                filter_parameter()
            )
        selected = {
            "name": "openapi",
            "version": "1",
            "providers": {},
            "components": {"tools": {"adapter": "openapi-http", "config": selected_config}},
        }
        catalog = {
            "schema_version": 1,
            "default": {"name": "openapi", "version": "1"},
            "profiles": [selected],
        }
        if backend == "temporal":
            catalog["kind"] = "temporal-profiles"
            selected["execution"] = {"enable_workflow_tools": True}
        profile_path.write_text(json.dumps(catalog))
        asyncio.run(asyncio.wait_for(run(calls), 35))
