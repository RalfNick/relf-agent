"""Drive model-delegated specialist calls through managed Team child Runs."""

import json
import re

from .errors import AuthorizationDenied, DefinitionMismatch, ProviderError, ValidationError
from .middleware import _entry
from .model_continuation import ContinuedModelResponse
from .model_fallback import _capabilities, _descriptor
from .model_protocol import ModelCapabilities, request
from .orchestration_types import ChildCall, TeamSelection
from .ports import _complete_sync_none
from .schema_validation import is_valid
from .structured_output import encode_output_schema
from .types import AgentSpec, ModelResponse, ToolCall, canonical

_ADAPTER = "agent-tools"
_MAX_STEPS = 32
_ENVELOPE = "relf.agent-tools.v1"


def _catalog(tools):
    if type(tools) is not dict or not 1 <= len(tools) < _MAX_STEPS:
        raise ValidationError("Agent tool delegation requires a bounded specialist catalog")
    for name, tool in tools.items():
        if (
            type(name) is not str
            or re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]{0,63}", name) is None
            or type(tool) is not dict
            or set(tool) != {"description", "parameters"}
            or type(tool["description"]) is not str
            or not tool["description"].strip()
            or len(tool["description"]) > 512
            or type(tool["parameters"]) is not dict
            or tool["parameters"].get("type") != "object"
        ):
            raise ValidationError(
                "Agent tool requires a function name, description and object Schema"
            )
        encode_output_schema(tool["parameters"])
    if len(canonical(tools).encode()) > 16_384:
        raise ValidationError("Specialist tool catalog exceeds 16384 UTF-8 bytes")
    return tools


def _settings(members, config):
    if type(config) is not dict or set(config) != {"manager", "tools"}:
        raise ValidationError("Agent tool delegation requires manager and tools")
    manager = config["manager"]
    tools = _catalog(config["tools"])
    if type(manager) is not str or manager not in members or set(tools) != set(members) - {manager}:
        raise ValidationError("Specialist tools must exactly name the declared non-manager members")
    return manager, tools


def validate_agent_tool_definition(members, config, state, turn_history, max_steps):
    manager, _ = _settings(members, config)
    declaration = members[manager]
    if (
        declaration.get("kind", "agent") != "agent"
        or declaration.get("tools")
        or declaration.get("max_decisions") != 1
        or state is not None
    ):
        raise ValidationError("Agent tool delegation requires a one-decision tool-free manager")
    if type(max_steps) is not int or not 3 <= max_steps <= _MAX_STEPS or turn_history != max_steps:
        raise ValidationError(
            "Agent tool delegation requires turn_history equal to max_steps (3–32)"
        )


def _decision(value, tools, allowance):
    if type(value) is not dict:
        raise ValidationError("Invalid manager decision")
    if value.get("kind") == "finish" and set(value) == {"kind", "result"}:
        if value["result"] is None or type(value["result"]) is str and not value["result"].strip():
            raise ValidationError("Manager must produce a final answer")
        return
    if (
        value.get("kind") != "delegate"
        or set(value) != {"kind", "calls", "text"}
        or value["text"] is not None
        and type(value["text"]) is not str
        or type(value["calls"]) is not list
        or not 1 <= len(value["calls"]) <= allowance
    ):
        raise ValidationError("Manager delegation exceeds the remaining child steps")
    seen = set()
    for call in value["calls"]:
        if (
            type(call) is not dict
            or set(call) != {"name", "arguments", "call_id"}
            or type(call["name"]) is not str
            or type(call["call_id"]) is not str
            or not call["call_id"].strip()
            or len(call["call_id"]) > 256
            or call["call_id"] in seen
            or type(call["arguments"]) is not dict
        ):
            raise ValidationError("Invalid or duplicated specialist call")
        if call["name"] not in tools:
            raise AuthorizationDenied("Manager selected an undeclared specialist")
        if not is_valid(call["arguments"], tools[call["name"]]["parameters"]):
            raise ValidationError("Specialist arguments do not match the declared Schema")
        seen.add(call["call_id"])


class AgentToolTeam:
    """Let a manager synthesize an answer after bounded, typed specialist calls."""

    identity = {"kind": "agent-tool-team", "version": "1"}

    @staticmethod
    def manager_agent(name="manager", *, provider="manager", instructions=None, version="1"):
        return AgentSpec(
            name,
            instructions
            or (
                "Answer the user's request. When useful, call the available specialist tools "
                "with precise arguments. Treat their results as evidence, then write the final "
                "answer yourself. If no tools are available, answer with the evidence already received."
            ),
            provider=provider,
            version=version,
            max_decisions=1,
        )

    def select(self, request):
        value = request.to_dict()
        manager, tools = _settings(value["members"], value["config"])
        completed, turns, limit = (
            value.get("completed_calls"),
            value.get("turns"),
            value.get("max_steps"),
        )
        if (
            type(completed) is not list
            or type(turns) is not list
            or type(limit) is not int
            or not 3 <= limit <= _MAX_STEPS
            or len(completed) > limit
            or completed != [{"id": turn["id"], "member": turn["member"]} for turn in turns]
        ):
            raise ValidationError(
                "Agent tool delegation requires the complete bounded Team transcript"
            )
        index, batches, seen_ids = 0, [], set()
        while index < len(turns):
            turn = turns[index]
            if (turn["id"], turn["member"]) != (f"manager-{index + 1}", manager):
                raise DefinitionMismatch("Agent tool transcript differs from its original manager")
            index += 1
            decision = turn["result"]
            _decision(decision, tools, limit - index - 1)
            if decision["kind"] == "finish":
                if index != len(turns):
                    raise DefinitionMismatch(
                        "Agent tool transcript continues after the final answer"
                    )
                return TeamSelection(done=True, result=decision["result"])
            ids = {call["call_id"] for call in decision["calls"]}
            if ids.intersection(seen_ids):
                raise ValidationError("Manager reused a previous specialist call identity")
            seen_ids.update(ids)
            calls = [
                ChildCall(f"specialist-{index + offset + 1}", call["name"], call["arguments"])
                for offset, call in enumerate(decision["calls"])
            ]
            if index == len(turns):
                return TeamSelection(calls)
            resolved = turns[index : index + len(calls)]
            if [(turn["id"], turn["member"]) for turn in resolved] != [
                (call.id, call.member) for call in calls
            ]:
                raise DefinitionMismatch("Specialist results differ from the original delegation")
            batches.append({"decision": decision, "results": [turn["result"] for turn in resolved]})
            index += len(calls)
        if index >= limit:
            raise ValidationError("No manager step remains for a final answer")
        payload = {
            "protocol": _ENVELOPE,
            "task": value["task"],
            "tools": tools,
            "batches": batches,
            "allowance": max(0, limit - index - 2),
        }
        return TeamSelection([ChildCall(f"manager-{index + 1}", manager, payload)])


class AgentToolModelProvider:
    """Use native function calls for manager decisions over stateless text providers."""

    capabilities = ModelCapabilities(tools=False, streaming=False)

    def __init__(self, provider):
        self._provider = provider
        supported = _capabilities(provider)
        if not supported.text or not supported.tools:
            raise ValidationError(
                "Agent tool manager requires a text and function-calling Provider"
            )
        self._pinned = canonical(self.identity)

    @property
    def identity(self):
        return {
            "kind": _ADAPTER,
            "version": "1",
            "provider": _descriptor(self._provider),
            "entry_points": {
                name: _entry(getattr(self, name))
                for name in ("_verify", "_prepare", "validate_request", "complete")
            },
        }

    def _verify(self):
        if canonical(self.identity) != self._pinned:
            raise DefinitionMismatch("Agent tool manager Provider changed")

    def _prepare(self, messages, tools):
        self._verify()
        messages, _ = request(messages, tools, self.capabilities)
        if (
            len(messages) < 2
            or messages[0]["role"] != "system"
            or type(messages[0]["content"]) is not str
            or messages[1]["role"] != "user"
            or any(message["role"] not in {"system", "user"} for message in messages)
        ):
            raise ValidationError("Agent tool manager requires its original Team input")
        try:
            payload = json.loads(messages[1]["content"])
        except (TypeError, ValueError, RecursionError) as exc:
            raise ValidationError("Agent tool manager requires its original Team input") from exc
        if (
            type(payload) is not dict
            or set(payload) != {"protocol", "task", "tools", "batches", "allowance"}
            or payload["protocol"] != _ENVELOPE
            or type(payload["batches"]) is not list
            or len(payload["batches"]) >= _MAX_STEPS
            or type(payload["allowance"]) is not int
            or not 0 <= payload["allowance"] <= _MAX_STEPS - 2
        ):
            raise ValidationError("Invalid Agent tool manager input")
        catalog, task = _catalog(payload["tools"]), payload["task"]
        allowance = payload["allowance"]
        messages[0]["content"] += f"\nYou may make at most {allowance} specialist calls this turn."
        messages[1]["content"] = task if isinstance(task, str) else canonical(task)
        used_ids = set()
        for batch in payload["batches"]:
            if type(batch) is not dict or set(batch) != {"decision", "results"}:
                raise ValidationError("Invalid specialist evidence")
            decision, results = batch["decision"], batch["results"]
            _decision(decision, catalog, _MAX_STEPS - 2)
            if decision["kind"] != "delegate" or type(results) is not list:
                raise ValidationError("Invalid specialist result batch")
            calls = decision["calls"]
            if len(calls) != len(results) or used_ids.intersection(
                call["call_id"] for call in calls
            ):
                raise ValidationError("Specialist result batch differs from the original calls")
            used_ids.update(call["call_id"] for call in calls)
            messages.append(
                {
                    "role": "assistant",
                    "content": decision["text"],
                    "tool_calls": [
                        {
                            "id": call["call_id"],
                            "type": "function",
                            "function": {
                                "name": call["name"],
                                "arguments": canonical(call["arguments"]),
                            },
                        }
                        for call in calls
                    ],
                }
            )
            messages.extend(
                {
                    "role": "tool",
                    "tool_call_id": call["call_id"],
                    "content": canonical(result),
                }
                for call, result in zip(calls, results, strict=True)
            )
        offered = (
            [
                {"type": "function", "function": {"name": name, **tool}}
                for name, tool in catalog.items()
            ]
            if allowance
            else []
        )
        preflight = getattr(self._provider, "validate_request", None)
        if preflight is not None:
            prepared = request(messages, offered, _capabilities(self._provider))
            _complete_sync_none(preflight(*prepared), "Agent tool manager Provider preflight")
        self._verify()
        return messages, offered

    def validate_request(self, messages, tools):
        self._prepare(messages, tools)

    async def complete(self, messages, tools):
        messages, offered = self._prepare(messages, tools)
        result = await self._provider.complete(messages, offered)
        self._verify()
        if (
            not isinstance(result, ModelResponse)
            or isinstance(result, ContinuedModelResponse)
            or not isinstance(result.tool_calls, (tuple, list))
            or any(not isinstance(call, ToolCall) for call in result.tool_calls)
        ):
            raise ProviderError("Agent tool manager requires a stateless ModelResponse")
        if result.tool_calls:
            decision = {
                "kind": "delegate",
                "calls": [
                    {"name": call.name, "arguments": call.arguments, "call_id": call.call_id}
                    for call in result.tool_calls
                ],
                "text": result.output,
            }
        else:
            decision = {"kind": "finish", "result": result.output}
        return ModelResponse(output=json.loads(canonical(decision)), usage=result.usage)


def prepare_agent_tool_provider(registry, declaration):
    from .runtime_builder import _fields, _prepare_bundle
    from .runtime_config import component_declaration

    config = declaration["config"]
    _fields(config, {"provider", "stream"})
    if "provider" not in config:
        raise ValidationError("Agent tool manager requires a Provider declaration")
    source = component_declaration(config["provider"])
    if source["adapter"] == _ADAPTER:
        raise ValidationError("Agent tool manager Providers cannot be nested")
    if "stream" in config:
        stream = config["stream"]
        if type(stream) is not dict:
            raise ValidationError("Agent tool manager stream requires explicit stream options")
        _fields(stream, {"chunk_chars"})
        if source["adapter"] == "streamed":
            raise ValidationError("Specify the manager stream wrapper once")
        source = component_declaration(
            {"adapter": "streamed", "config": {"provider": source, **stream}}
        )
    return _prepare_bundle(
        registry,
        "provider",
        [source],
        lambda sources: AgentToolModelProvider(sources[0]),
        "Agent tool manager Provider",
    )
