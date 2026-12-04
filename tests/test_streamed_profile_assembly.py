"""The streamed Provider can be selected and closed by a Profile."""

import asyncio

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_streamed_provider_lifetime import Iterator, Provider


def profile(inner, **config):
    return r.RuntimeProfile(
        "streamed",
        "1",
        {"default": {"adapter": "streamed", "config": {"provider": inner, **config}}},
        {"stream_updates": {"adapter": "bounded", "config": {"include_tool_arguments": True}}},
    )


@pytest.mark.parametrize("chunk_chars", [False, 0, 257])
def test_invalid_stream_declaration_fails_before_building_provider_or_database(
    tmp_path, chunk_chars
):
    registry = r.ComponentRegistry()
    created = []
    registry.register("provider", "fixture", lambda config, context: created.append(True))
    builder = r.RuntimeBuilder(registry)
    selected = profile({"adapter": "fixture"}, chunk_chars=chunk_chars)
    path = tmp_path / "invalid.sqlite"
    with pytest.raises(ValidationError, match="chunk_chars"):
        asyncio.run(builder.abuild(selected, path))
    assert created == [] and not path.exists()


def test_streamed_profile_preflights_async_lifetime_and_continuation(tmp_path):
    builder = r.RuntimeBuilder()
    path = tmp_path / "unchecked.sqlite"
    selected = profile({"adapter": "chat-completions", "config": {"model": "fixture"}})
    with pytest.raises(ValidationError, match="abuild"):
        builder.build(selected, path)
    assert not path.exists()
    selected = profile({"adapter": "gemini-functions", "config": {"model": "fixture"}})
    with pytest.raises(ValidationError, match="continuation"):
        asyncio.run(builder.abuild(selected, path))
    assert not path.exists()


@pytest.mark.parametrize("source_factory_mode", ["sync", "async"])
def test_owned_iterator_is_retried_before_the_inner_resource_closes(tmp_path, source_factory_mode):
    async def scenario():
        closed = []

        class Client:
            async def aclose(self):
                closed.append("client")

        class Faulty(Iterator):
            async def aclose(self):
                closed.append("iterator")
                await super().aclose()

        iterator = Faulty()
        provider = Provider(iterator)
        registry = r.ComponentRegistry()

        def source(config, context):
            context.own_async(Client())
            return provider

        async def asource(config, context):
            await asyncio.sleep(0)
            return source(config, context)

        if source_factory_mode == "sync":
            registry.register("provider", "fixture", source)
        else:
            registry.register_async("provider", "fixture", asource)
        opened = await r.RuntimeBuilder(registry).abuild(
            profile({"adapter": "fixture"}, chunk_chars=8), tmp_path / "runs.sqlite"
        )
        wrapped = opened.providers["default"]
        handle = opened.submit(
            r.AgentSpec("inventory", "Return result"), "read", command_id="submit"
        )
        assert (await opened.drive(handle.run_id)).result == "known"
        assert wrapped.pending_stream_closes == 1
        try:
            with pytest.raises(ValidationError, match="cleanup remains pending"):
                await opened.aclose()
            assert closed == ["iterator", "iterator"]
        finally:
            iterator.fail = False
            await opened.aclose()
        await opened.aclose()
        assert provider.calls == 1 and closed == ["iterator", "iterator", "iterator", "client"]
        with pytest.raises(r.RuntimeClosed, match="closed"):
            await wrapped.complete([], [])

    asyncio.run(scenario())


def test_rejected_source_cleans_up_its_explicitly_owned_resource(tmp_path):
    async def scenario():
        calls = []

        class Plain:
            async def aclose(self):
                calls.append("close")

        registry = r.ComponentRegistry()
        registry.register("provider", "plain", lambda config, context: context.own_async(Plain()))
        with pytest.raises(ValidationError, match="async iterator"):
            await r.RuntimeBuilder(registry).abuild(
                profile({"adapter": "plain"}), tmp_path / "plain.sqlite"
            )
        assert calls == ["close"]

    asyncio.run(scenario())


def test_profile_does_not_close_an_unregistered_source(tmp_path):
    async def scenario():
        class Borrowed(Provider):
            async def aclose(self):
                pytest.fail("The factory retained its Provider")

        source = Borrowed(Iterator())
        registry = r.ComponentRegistry()
        registry.register("provider", "borrowed", lambda config, context: source)
        opened = await r.RuntimeBuilder(registry).abuild(
            profile({"adapter": "borrowed"}), tmp_path / "borrowed.sqlite"
        )
        await opened.aclose()

    asyncio.run(scenario())
