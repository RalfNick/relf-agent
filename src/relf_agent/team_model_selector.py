"""Use a registered tool-free Team member to make durable routing choices."""

from .errors import AuthorizationDenied, ValidationError
from .orchestration_types import ChildCall, TeamSelection
from .types import AgentSpec


def _config(members, config):
    selector = config.get("selector")
    if config.keys() - {"selector", "descriptions", "allow_repeat"} or (
        type(selector) is not str or selector not in members or len(members) < 2
    ):
        raise ValidationError("Model selector requires a registered selector and business members")
    candidates = [member for member in members if member != selector]
    descriptions = config.get("descriptions", {})
    if (
        type(descriptions) is not dict
        or descriptions.keys() - set(candidates)
        or any(type(text) is not str or len(text) > 512 for text in descriptions.values())
        or type(config.get("allow_repeat", False)) is not bool
    ):
        raise ValidationError("Model selector descriptions/repeat options are invalid")
    return selector, candidates, descriptions


def validate_selector_definition(members, config, state_access, turn_history, max_steps):
    selector, _, _ = _config(members, config)
    member = members[selector]
    if (
        member.get("kind", "agent") != "agent"
        or member.get("tools")
        or member.get("max_decisions") != 1
    ):
        raise ValidationError("Model selector must be a tool-free Agent with one decision")
    if state_access.get(selector, {}).get("write"):
        raise ValidationError("Model selector cannot write Team state")
    if turn_history is None or max_steps is None or max_steps % 2:
        raise ValidationError("Model selector requires turn_history and an even max_steps")


class ModelSelectorTeam:
    """Propose selector and worker calls from the original adopted results."""

    identity = {"kind": "model-selector-team", "version": "1"}

    @staticmethod
    def selector_agent(name="selector", *, provider="default", instructions=None, version="1"):
        return AgentSpec(
            name,
            instructions
            or (
                "Return a JSON object. Choose the next business member from the supplied candidates using the task "
                "and completed results. When the current result satisfies the task and may_finish "
                'is true, return {"kind":"finish"}. Otherwise return '
                '{"kind":"select","member":"candidate-name"}. '
                "The business input may be wrapped in the input field."
            ),
            provider=provider,
            version=version,
            max_decisions=1,
            output_schema={
                "oneOf": [
                    {
                        "type": "object",
                        "properties": {"kind": {"const": "finish"}},
                        "required": ["kind"],
                        "additionalProperties": False,
                    },
                    {
                        "type": "object",
                        "properties": {
                            "kind": {"const": "select"},
                            "member": {"type": "string", "minLength": 1, "maxLength": 64},
                        },
                        "required": ["kind", "member"],
                        "additionalProperties": False,
                    },
                ]
            },
        )

    def select(self, request):
        value = request.to_dict()
        config = value["config"]
        selector, candidates, descriptions = _config(value["members"], config)
        completed, turns, limit = (
            value.get("completed_calls"),
            value.get("turns"),
            value.get("max_steps"),
        )
        if (
            type(completed) is not list
            or type(turns) is not list
            or type(limit) is not int
            or not 2 <= limit <= 256
            or limit % 2
            or len(completed) > limit
        ):
            raise ValidationError("Model selector requires bounded previous turns")
        workers = completed[1::2]
        if (
            any(call["member"] != selector for call in completed[::2])
            or any(call["member"] not in candidates for call in workers)
            or bool(workers) != bool(turns)
            or (
                turns
                and [{"id": t["id"], "member": t["member"]} for t in turns]
                != workers[-len(turns) :]
            )
        ):
            raise ValidationError("Model selector received inconsistent child results")
        if len(completed) == limit:
            return TeamSelection(done=True, result=turns[-1]["result"])
        if workers and len(candidates) > 1 and not config.get("allow_repeat", False):
            candidates.remove(workers[-1]["member"])
        number = len(workers) + 1
        payload = {"task": value["task"], "turns": turns}
        if len(completed) % 2 == 0:
            selection_input = {
                **payload,
                "candidates": [
                    {"member": candidate, "description": descriptions.get(candidate, "")}
                    for candidate in candidates
                ],
                "may_finish": bool(workers),
            }
            return TeamSelection([ChildCall(f"select-{number}", selector, selection_input)])

        decision = value["results"].get(selector)
        if decision == {"kind": "finish"}:
            if not turns:
                raise ValidationError("Model selector requires a business result before finishing")
            return TeamSelection(done=True, result=turns[-1]["result"])
        if (
            type(decision) is not dict
            or decision.keys() != {"kind", "member"}
            or decision["kind"] != "select"
        ):
            raise ValidationError("Model selector must return a select or finish directive")
        if decision["member"] not in candidates:
            raise AuthorizationDenied("Model selector chose a member outside its candidate list")
        return TeamSelection([ChildCall(f"turn-{number}", decision["member"], payload)])
