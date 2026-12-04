"""Pure selection and adoption checks for a model's offered tool descriptions."""

from contextvars import ContextVar
from dataclasses import dataclass
from types import MappingProxyType

from .errors import ValidationError
from .harness import ModelRequest, NativeHarness
from .skill_selection import tokens
from .vision import text_content

_KIND = "lexical-tool-selection"
_TASK_KIND = "task-tool-selection"
_FOLLOWUP_KIND = "followup-tool-selection"
_task: ContextVar[str | None] = ContextVar("tool_selection_task", default=None)
_recent_tool: ContextVar[str | None] = ContextVar("recent_committed_tool", default=None)


def prepare_with_task(harness, spec, messages, tools, *, history, recent_tool=None):
    # The execution history starts with the instructions and original node input.
    # Context adapters may add or rearrange user messages in the provider request.
    task = None
    if len(history) > 1 and history[1].get("role") == "user":
        task = history[1].get("content")
    token = _task.set(task)
    tool_token = _recent_tool.set(recent_tool)
    try:
        return harness.prepare(spec, messages, tools)
    finally:
        _recent_tool.reset(tool_token)
        _task.reset(token)


def uses_followups(identity):
    while identity.get("kind") == "guarded-harness":
        component = identity.get("harness")
        identity = component.get("identity") if isinstance(component, dict) else None
        if not isinstance(identity, dict):
            return False
    return identity.get("kind") == _FOLLOWUP_KIND and identity.get("version") == "1"


def recent_committed_tool(actions, history, node):
    """Route from the last original tool message and its confirmed Action."""
    message = next((item for item in reversed(history) if item["role"] == "tool"), None)
    if message is None:
        return None
    action = next(
        (
            item
            for item in reversed(actions)
            if item["kind"] == "tool"
            and item["node"] == node
            and item["call_id"] == message["tool_call_id"]
        ),
        None,
    )
    if (
        action is None
        or action["status"] != "completed"
        or not action.get("receipt")
        or action.get("output_policy_state") in {"blocked", "replaced"}
    ):
        return None
    return action["tool"]


def tool_calls_were_offered(identity, descriptions, names):
    if (
        identity.get("kind") not in (_KIND, _TASK_KIND, _FOLLOWUP_KIND, "guarded-harness")
        or identity.get("offered_tools_protocol") != 1
    ):
        return True
    if type(descriptions) is not list:
        return False
    offered = {item["function"]["name"] for item in descriptions}
    return all(name in offered for name in names)


@dataclass(frozen=True, kw_only=True)
class LexicalToolSelectionHarness(NativeHarness):
    """Offer a stable, bounded selection from the current Agent's permitted tools."""

    max_tools: int = 8
    always_include: tuple[str, ...] = ()

    def __post_init__(self):
        if type(self.max_tools) is not int or not 1 <= self.max_tools <= 64:
            raise ValidationError("Tool selection max_tools requires an integer from 1 to 64")
        names = self.always_include
        if (
            type(names) not in (list, tuple)
            or len(names) > self.max_tools
            or any(type(name) is not str or not name.strip() or len(name) > 128 for name in names)
            or len(set(names)) != len(names)
        ):
            raise ValidationError("Tool selection always_include requires unique, bounded names")
        object.__setattr__(self, "always_include", tuple(names))

    @property
    def identity(self):
        return {
            "kind": _KIND,
            "version": "1",
            "offered_tools_protocol": 1,
            "max_tools": self.max_tools,
            "always_include": list(self.always_include),
        }

    def prepare(self, spec, messages, tools):
        user = next(
            (value.get("content") for value in reversed(messages) if value.get("role") == "user"),
            "",
        )
        query = tokens(text_content(user)[:8192].replace("_", " "))
        always = set(self.always_include)

        def rank(value):
            function = value["function"]
            name = function["name"]
            score = 2 * len(query & tokens(name.replace("_", " ")))
            score += len(query & tokens(function["description"][:2048]))
            return (name not in always, -score)

        selected = sorted(tools, key=rank)[: self.max_tools]
        return ModelRequest(messages, selected)


@dataclass(frozen=True, kw_only=True)
class TaskToolSelectionHarness(LexicalToolSelectionHarness):
    """Rank tools against the original node task supplied by Local or Temporal."""

    @property
    def identity(self):
        return {**super().identity, "kind": _TASK_KIND}

    def prepare(self, spec, messages, tools):
        task = _task.get()
        if task is None:
            raise ValidationError("Task tool selection requires an original runtime task")
        selection = super().prepare(spec, [{"role": "user", "content": task}], tools)
        return ModelRequest(messages, selection.tools)


def _valid_name(value):
    return type(value) is str and value.strip() and len(value) <= 128


@dataclass(frozen=True, kw_only=True)
class FollowUpToolSelectionHarness(TaskToolSelectionHarness):
    """Prioritize host-configured follow-ups to an adopted tool result."""

    followups: dict[str, tuple[str, ...]]

    def __post_init__(self):
        super().__post_init__()
        if type(self.followups) is not dict or not 1 <= len(self.followups) <= 64:
            raise ValidationError("Tool followups require one to sixty-four source tools")
        rules = {}
        for source, names in self.followups.items():
            if (
                not _valid_name(source)
                or type(names) not in (list, tuple)
                or not 1 <= len(names) <= 64
                or any(not _valid_name(name) for name in names)
                or len(set(names)) != len(names)
            ):
                raise ValidationError("Tool followups require distinct, bounded tool names")
            rules[source] = tuple(names)
        object.__setattr__(self, "followups", MappingProxyType(rules))

    @property
    def identity(self):
        return {
            **super().identity,
            "kind": _FOLLOWUP_KIND,
            "followups": {source: list(names) for source, names in self.followups.items()},
        }

    def prepare(self, spec, messages, tools):
        ranked = TaskToolSelectionHarness.prepare(self, spec, messages, tools)
        next_names = self.followups.get(_recent_tool.get())
        if not next_names:
            return ranked
        available = {tool["function"]["name"]: tool for tool in tools}
        fallback = [item["function"]["name"] for item in ranked.tools]
        fixed = [name for name in fallback if name in self.always_include]
        priority = dict.fromkeys([*fixed, *next_names, *fallback])
        selected = [available[name] for name in priority if name in available]
        return ModelRequest(ranked.messages, selected[: self.max_tools])
