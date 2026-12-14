"""Resolve ordinary graph Tool arguments before publishing an approval."""

from datetime import timedelta

from .errors import DefinitionMismatch, RalfError, ValidationError
from .temporal_node_protocol import (
    DIRECT_PROTOCOL,
    MARKER,
    direct_input,
    is_node_request,
    validate_node_identity,
    validate_node_request,
    validate_prepared_arguments,
)
from .workflow_executors import is_alias

ACTIVITY = "ralf.temporal.prepare-graph-tool.v1"
_CLOSED = {"succeeded", "failed", "cancelled", "cancelling"}


def selected(request, manifest):
    return (
        manifest.get(DIRECT_PROTOCOL) == 1
        and is_node_request(request)
        and not is_alias(request["definition"]["steps"][0]["tool"])
    )


async def prepare(workflow, activity_timeout):
    """The recorded activity result fixes defaults and runs the original guard."""
    state = workflow.state
    if (
        state.state in _CLOSED
        or not selected(state.request, state.manifest)
        or hasattr(state, "direct_tool_arguments")
    ):
        return
    from temporalio.common import RetryPolicy
    from temporalio.exceptions import ActivityError

    envelope = {
        "runtime_manifest": state.manifest,
        "request": state.request,
        "release_digest": state.release_digest,
        "scope": state.scope,
        "run_id": state.run_id,
        "command_id": state.request[MARKER]["command_id"],
        "execution_epoch": state.epoch,
    }
    try:
        response = await workflow._execute_activity(
            ACTIVITY,
            envelope,
            start_to_close_timeout=activity_timeout,
            schedule_to_close_timeout=2 * activity_timeout + timedelta(seconds=5),
            retry_policy=RetryPolicy(maximum_attempts=2),
            activity_id=state.run_id + ":prepare-tool",
        )
        if state.state in _CLOSED:
            return
        if not response["ok"]:
            state.state, state.error = "failed", {"code": response["code"]}
            state._emit("run_failed", state.error)
            return
        arguments = response["arguments"]
        validate_prepared_arguments(state.request, state.manifest, arguments)
        name = state.step["tool"]
        if direct_input(name, state.manifest):
            from .temporal_user_input import authorization_evidence
            from .types import digest

            expected = authorization_evidence(
                digest(envelope),
                name,
                arguments,
                state.manifest["tools"][name],
                state.manifest["policy"],
            )
            if response.get("input_authorization") != expected:
                raise DefinitionMismatch("Workflow input lacks its original authorization")
        state.direct_tool_arguments = arguments
    except (ActivityError, RalfError) as exc:
        if state.state not in _CLOSED:
            state.state, state.error = "failed", {"code": getattr(exc, "code", "activity_failed")}
            state._emit("run_failed", state.error)


def registered_activity(runtime):
    from temporalio import activity

    @activity.defn(name=ACTIVITY)
    async def prepare_tool(envelope: dict) -> dict:
        from .temporal_bindings import request_release_digest

        try:
            body = envelope["request"]
            manifest = envelope["runtime_manifest"]
            info = activity.info()
            if (
                info.workflow_id != envelope["run_id"]
                or info.workflow_run_id != envelope["execution_epoch"]
                or not selected(body, manifest)
            ):
                raise DefinitionMismatch("Graph Tool preparation requires its original execution")
            runtime.validate_release(manifest)
            validate_node_request(body, manifest)
            validate_node_identity(
                body, envelope["scope"], envelope["run_id"], envelope["command_id"]
            )
            if envelope["release_digest"] != request_release_digest(body, manifest):
                raise DefinitionMismatch("Graph Tool preparation changed its Release")
            name = body["definition"]["steps"][0]["tool"]
            tool = runtime.tools.get(name)
            arguments = tool.resolve_arguments(body["input"])
            validate_prepared_arguments(body, manifest, arguments)
            evidence = {}
            if direct_input(name, manifest):
                from .temporal_user_input import authorize_tool
                from .user_input import input_tool_policy

                policy = input_tool_policy(tool)
                if policy is None or policy.identity != manifest["user_input_tools"][name]:
                    raise DefinitionMismatch("Workflow input tool lost its original identity")
                evidence = authorize_tool(runtime, tool, arguments, envelope)
            runtime.validate_release(manifest)
            return {"ok": True, "arguments": arguments, **evidence}
        except RalfError as exc:
            return {"ok": False, "code": exc.code}
        except (KeyError, TypeError):
            return {"ok": False, "code": ValidationError.code}

    return prepare_tool
