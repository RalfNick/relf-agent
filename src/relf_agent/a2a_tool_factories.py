"""Explicit Profile peers for the managed native A2A receipt contract."""

import re
from dataclasses import asdict
from urllib.parse import urlsplit

from .a2a import A2AClient, A2AContextToolSource, A2AToolSource, _timeout, _url
from .errors import ValidationError
from .messaging import _integer, _text
from .remote_factories import _env
from .tool_sources import ToolPolicy, register_tool_source
from .tools import ToolRegistry
from .types import credits, digest

_REQUIRED = {"name", "url", "version", "bearer_token_env"}
_CLIENT = {"timeout", "max_response_bytes"}
_SOURCE = {"description", "poll_timeout", "poll_interval"}
_OPTIONAL = _CLIENT | _SOURCE | {"cost", "requires_approval", "contextual"}


class _ProfileA2AToolSource(A2AToolSource):
    def __init__(self, client, *, credential_binding, **options):
        self._credential_binding = credential_binding
        super().__init__(client, **options)

    @property
    def identity(self):
        return {**super().identity, "credentialBinding": self._credential_binding}


class _ProfileA2AContextToolSource(_ProfileA2AToolSource, A2AContextToolSource):
    pass


def _peers(config):
    if (
        type(config) is not dict
        or set(config) != {"peers"}
        or type(config["peers"]) is not list
        or not 1 <= len(config["peers"]) <= 32
    ):
        raise ValidationError("A2A tools require one to thirty-two declared peers")
    names, peers = set(), []
    for value in config["peers"]:
        if type(value) is not dict or not _REQUIRED <= value.keys() <= _REQUIRED | _OPTIONAL:
            raise ValidationError("A2A peer requires name, URL, version and bearer token reference")
        name = value["name"]
        _text(name, "A2A tool name")
        if name in names:
            raise ValidationError("A2A peers duplicate a local tool name")
        names.add(name)
        url = _url(value["url"])
        endpoint = urlsplit(url)
        if endpoint.scheme != "https" and endpoint.hostname not in {
            "localhost",
            "127.0.0.1",
            "::1",
        }:
            raise ValidationError(
                "A2A bearer credentials require HTTPS or a loopback HTTP endpoint"
            )
        _text(value.get("description", "Invoke the remote agent"), "A2A tool description")
        for key in {"timeout", "poll_timeout", "poll_interval"} & value.keys():
            _timeout(value[key])
        if "max_response_bytes" in value:
            _integer(value["max_response_bytes"], "A2A response byte limit", 1024, 262144)
        _text(value["version"], "A2A tool version")
        if type(value.get("requires_approval", True)) is not bool:
            raise ValidationError("A2A approval policy must be a boolean")
        if type(value.get("contextual", False)) is not bool:
            raise ValidationError("A2A managed Context selection must be a boolean")
        credits(value.get("cost", 1))
        token = _env(value, "bearer_token_env")
        if re.fullmatch(r"[\x21-\x7e]+", token) is None:
            raise ValidationError("A2A bearer token must contain visible ASCII")
        peers.append((value, url, token))
    return peers


def validate(config):
    _peers(config)


async def build(config, context):
    registry = ToolRegistry()
    for value, url, token in _peers(config):
        client = context.own_async(
            A2AClient(
                url,
                protocol_version="1.0",
                native_receipts=True,
                headers={"Authorization": "Bearer " + token},
                **{key: value[key] for key in _CLIENT & value.keys()},
            )
        )
        source_type = (
            _ProfileA2AContextToolSource if value.get("contextual") else _ProfileA2AToolSource
        )
        source = source_type(
            client,
            name=value["name"],
            credential_binding=digest([asdict(context.scope), value["bearer_token_env"]]),
            **{key: value[key] for key in _SOURCE & value.keys()},
        )
        policy = ToolPolicy(
            version=value["version"],
            effect="queryable_write",
            effect_key_argument="message_id",
            requires_approval=value.get("requires_approval", True),
            cost=value.get("cost", 1),
            reconciler=source.reconcile,
        )
        await register_tool_source(registry, source, policies={value["name"]: policy})
    return registry


def register_a2a_tools(registry):
    registry.register_async("tools", "a2a", build, validator=validate)
