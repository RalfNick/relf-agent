import asyncio
import json

import pytest

from relf_agent import (
    AgentSpec,
    ComponentRegistry,
    Document,
    ModelResponse,
    RuntimeBuilder,
    RuntimeProfile,
    load_catalog,
    recommended_profile,
)
from relf_agent.errors import DefinitionMismatch, ValidationError
from relf_agent.rag_evaluation import _offered_references


def declaration():
    return {
        "type": "http",
        "config": {"model": "fixture", "base_url": "http://127.0.0.1:1/v2", "anonymous": True},
    }


def profile(adapter="sqlite-hybrid-rerank-http", **options):
    return RuntimeProfile(
        "rerank",
        "1",
        {"default": {"adapter": "offline-echo"}},
        {"knowledge": {"adapter": adapter, "config": {"reranker": declaration(), **options}}},
    )


def test_hash_http_combination_is_explicit_async_lazy_and_owned(tmp_path):
    selected = profile()
    builder = RuntimeBuilder(base_dir=tmp_path)
    with pytest.raises(ValidationError):
        builder.build(selected, tmp_path / "missing.sqlite")
    assert not (tmp_path / "missing.sqlite").exists()

    async def run():
        instance = await builder.abuild(selected, tmp_path / "runs.sqlite")
        ranker = instance.knowledge.retriever.reranker
        assert ranker.identity["protocol"] == "indexed-results-v1" and ranker._client is None
        await instance.aclose()
        assert ranker._closed

    asyncio.run(run())


def test_semantic_profile_reranker_roundtrips_without_changing_original_presets(tmp_path):
    embed = {
        "type": "openai",
        "config": {
            "model": "embed",
            "dimensions": 2,
            "base_url": "http://127.0.0.1:1/v1",
            "anonymous": True,
        },
    }
    plain = recommended_profile("semantic-knowledge", embedding=embed)
    new = recommended_profile("semantic-knowledge", embedding=embed, reranker=declaration())
    assert plain.components["knowledge"]["config"]["reranker"] == "preserve-order"
    assert new.components["knowledge"]["config"]["reranker"] == declaration()
    payload = {
        "schema_version": 1,
        "default": {"name": new.name, "version": new.version},
        "profiles": [
            {
                "name": new.name,
                "version": new.version,
                "providers": new.providers,
                "components": new.components,
            }
        ],
    }
    path = tmp_path / "profile.json"
    path.write_text(json.dumps(payload))
    assert load_catalog(path).default.identity == new.identity

    async def run():
        instance = await RuntimeBuilder(base_dir=tmp_path).abuild(new, tmp_path / "runs.sqlite")
        ranker = instance.knowledge.retriever.reranker
        embed = instance.knowledge.retriever.retrievers["vector"].embedding
        assert ranker._client is None and embed._client is None
        await instance.aclose()
        assert ranker._closed and embed._closed

    asyncio.run(run())


def test_nested_reranker_toml_decl_is_explicit(tmp_path):
    path = tmp_path / "runtime.toml"
    path.write_text("""schema_version = 1
[default]
name = "rerank"
version = "1"
[[profiles]]
name = "rerank"
version = "1"
[profiles.providers.default]
adapter = "offline-echo"
[profiles.components.knowledge]
adapter = "sqlite-hybrid-rerank-http"
[profiles.components.knowledge.config.reranker]
type = "http"
[profiles.components.knowledge.config.reranker.config]
model = "fixture"
base_url = "http://127.0.0.1:1/v2"
anonymous = true
""")
    assert load_catalog(path).default.identity == profile().identity


def test_document_diversity_pins_sources_and_original_run_on_reopen(tmp_path):
    requests = []

    class Provider:
        identity = {"kind": "rerank-diversity-fixture", "version": "1"}

        async def complete(self, messages, tools):
            requests.append(messages)
            return ModelResponse(output="done")

    registry = ComponentRegistry()
    registry.register("provider", "capturing-rerank", lambda config, context: Provider())
    builder = RuntimeBuilder(registry, base_dir=tmp_path)
    path = tmp_path / "runs.sqlite"

    def selected(kind):
        return RuntimeProfile(
            "rerank",
            "1",
            {"default": {"adapter": "capturing-rerank"}},
            {
                "knowledge": {
                    "adapter": "sqlite-hybrid",
                    "config": {
                        "namespace": "manuals",
                        "chunk_size": 14,
                        "overlap": 0,
                        "limit": 2,
                        "reranker": kind,
                    },
                }
            },
        )

    initial = selected("document-diversity")
    default = selected("preserve-order")
    agent = AgentSpec("answer", "Use the manuals as evidence.")
    question = "pump pressure"

    async def run():
        async with await builder.abuild(initial, path) as runtime:
            hybrid = runtime.knowledge.retriever
            for doc in (
                Document("a", "pump pressure!pump pressure!"),
                Document("b", "pump cutout!"),
            ):
                hybrid.store.put(runtime.scope, "manuals", doc, expected_version=0)
                await hybrid.retrievers["vector"].index_document(
                    runtime.scope, "manuals", doc.document_id
                )
            receipt = runtime.submit(agent, question, command_id="ask")

        async with await builder.abuild(default, path) as runtime:
            refs = await runtime.knowledge.references(runtime.scope, question)
            assert [ref["value"]["document_id"] for ref in refs] == ["a", "a"]
            with pytest.raises(DefinitionMismatch):
                await runtime.drive(receipt.run_id)
            assert runtime.status(receipt.run_id).state == "queued"
            assert requests == []

        async with await builder.abuild(initial, path) as runtime:
            assert runtime.submit(agent, question, command_id="ask") == receipt
            snapshot = await runtime.drive(receipt.run_id)
            assert snapshot.state == "succeeded"
            run = runtime.store.run(receipt.run_id)
            assert (
                run["manifest"]["knowledge"]["retriever"]["reranker"]["kind"]
                == "document-diversity"
            )
            model = next(action for action in run["actions"] if action["kind"] == "model")
            visible = _offered_references(model, runtime.scope)
            assert [ref["value"]["document_id"] for ref in visible] == ["a", "b"]
            assert visible[1]["_offered_text"] == "pump cutout!"
            assert requests == [model["request"]["messages"]]

        async with await builder.abuild(initial, path) as runtime:
            assert await runtime.drive(receipt.run_id) == snapshot
            assert runtime.submit(agent, question, command_id="ask") == receipt
            assert len(requests) == 1

    asyncio.run(run())


@pytest.mark.parametrize(
    "damage",
    [
        {"type": "unknown", "config": {}},
        {"type": "http", "config": {"model": "m"}},
        {
            "type": "http",
            "config": {
                "model": "m",
                "base_url": "http://localhost/v2",
                "anonymous": True,
                "max_documents": True,
            },
        },
    ],
)
def test_invalid_reranker_config_has_no_database_side_effect(tmp_path, damage):
    selected = profile(reranker=damage)

    async def run():
        with pytest.raises(ValidationError):
            await RuntimeBuilder(base_dir=tmp_path).abuild(selected, tmp_path / "missing.sqlite")
        assert not (tmp_path / "missing.sqlite").exists()

    asyncio.run(run())


def test_pure_knowledge_factory_rejects_http_rerank_before_database(tmp_path):
    with pytest.raises(ValidationError):
        RuntimeBuilder(base_dir=tmp_path).build(
            profile("sqlite-hybrid"), tmp_path / "missing.sqlite"
        )
    assert not (tmp_path / "missing.sqlite").exists()


def test_later_factory_failure_closes_owned_reranker_and_source(tmp_path, monkeypatch):
    from relf_agent import HTTPReranker

    closed = []
    original = HTTPReranker.aclose

    async def close(self):
        await original(self)
        closed.append(self)

    monkeypatch.setattr(HTTPReranker, "aclose", close)
    registry = ComponentRegistry()

    def fails(c, ctx):
        raise ValidationError("later factory failed")

    registry.register("verifier", "fail", fails)
    base = profile()
    selected = RuntimeProfile(
        base.name,
        base.version,
        base.providers,
        {**base.components, "verifier": {"adapter": "fail"}},
    )

    async def run():
        with pytest.raises(ValidationError, match="later factory"):
            await RuntimeBuilder(registry, base_dir=tmp_path).abuild(
                selected, tmp_path / "runs.sqlite"
            )
        assert len(closed) == 1 and closed[0]._closed

    asyncio.run(run())
