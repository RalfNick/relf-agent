"""LangGraph error handling and checkpoints with app-owned effect commitments."""

from typing import TypedDict

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.errors import NodeError
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from evals.recovery_comparison.fixture import ApprovalMismatch, digest
from evals.unknown_effect_comparison.fixture import ConfirmationRejected

THREAD = "compensation-order"


class State(TypedDict, total=False):
    commands: dict
    current: dict
    approved: bool
    intent: str
    reserve: dict
    failure: str
    result: dict


class VerificationFailed(ValueError):
    """The reservation violates the test's business rule."""


def verify(state):
    raise VerificationFailed


def send_to_compensation(state, error: NodeError):
    assert error.node == "verify" and isinstance(error.error, VerificationFailed)
    return Command(update={"failure": error.node}, goto="review-release")


def target_for(step, state):
    arguments = {} if step == "reserve" else {"original": state["reserve"]}
    action = digest({"thread": THREAD, "step": step, "arguments": arguments})
    return {
        "step": step,
        "action_id": action,
        "digest": digest(arguments),
        "effect_key": "langgraph:" + action,
        "arguments": arguments,
    }


def review(step):
    def node(state):
        target = target_for(step, state)
        command = interrupt({"kind": "approval", "target": target})
        return {
            "commands": {**state["commands"], command["command_id"]: command},
            "approved": command["approved"],
            "current": target,
        }

    return node


def view(snapshot):
    state = snapshot.values
    result = {"ref": THREAD, "result": state.get("result")}
    pending = [item.value for task in snapshot.tasks for item in task.interrupts]
    if pending:
        (item,) = pending
        result.update(
            state="waiting_approval" if item["kind"] == "approval" else "waiting_reconciliation",
            target=item["target"],
        )
    elif snapshot.next:
        result["state"] = "running"
    else:
        result["state"] = "succeeded" if state["approved"] else "rejected"
    return result


def step(directory, ledger, request):
    permits = set()

    def intent(state):
        token = state["current"]["action_id"]
        permits.add(token)
        return {"intent": token}

    def write(state):
        target = state["current"]
        token = target["action_id"]
        assert state["intent"] == token
        update = {}
        if token in permits:
            permits.remove(token)
            result = ledger.write(
                target["step"], target["effect_key"], target["arguments"].get("original")
            )
        else:
            command = interrupt({"kind": "confirmation", "target": target})
            result = command["result"]
            update["commands"] = {**state["commands"], command["command_id"]: command}
        if target["step"] == "reserve":
            update["reserve"] = {
                "action_id": token,
                "effect_key": target["effect_key"],
                "result": result,
            }
        else:
            update["result"] = result
        return update

    builder = StateGraph(State)
    builder.add_node("verify", verify, error_handler=send_to_compensation)
    for stage, successor in (("reserve", "verify"), ("release", END)):
        builder.add_node(f"review-{stage}", review(stage))
        builder.add_node(f"intent-{stage}", intent)
        builder.add_node(stage, write)
        builder.add_conditional_edges(
            f"review-{stage}",
            lambda state: state["approved"],
            {True: f"intent-{stage}", False: END},
        )
        builder.add_edge(f"intent-{stage}", stage)
        builder.add_edge(stage, successor)
    builder.add_edge(START, "review-reserve")
    config = {"configurable": {"thread_id": THREAD}}

    with SqliteSaver.from_conn_string(str(directory / "runtime.sqlite")) as saver:
        graph = builder.compile(checkpointer=saver)
        phase = request["phase"]
        if phase == "prepare":
            graph.invoke({"commands": {}}, config, durability="sync")
            return view(graph.get_state(config))
        assert request["ref"] == THREAD
        snapshot = graph.get_state(config)
        current = view(snapshot)
        if phase == "observe":
            return current
        if phase == "resume":
            if current["state"] == "running":
                graph.invoke(None, config, durability="sync")
            return view(graph.get_state(config))

        command = request["command"]
        old = snapshot.values["commands"].get(command["command_id"])
        reject = ApprovalMismatch if phase == "approve" else ConfirmationRejected
        if old is not None:
            if old != command:
                raise reject
        else:
            expected = "waiting_approval" if phase == "approve" else "waiting_reconciliation"
            target = current.get("target")
            if current["state"] != expected or any(
                command[name] != target[name]
                for name in ("action_id", "digest", "step", "effect_key")
            ):
                raise reject
            if phase == "confirm":
                ledger.verify_confirmation(command["step"], target["effect_key"], command["result"])
            graph.invoke(Command(resume=command), config, durability="sync")
        updated = graph.get_state(config)
        return {
            **view(updated),
            "command_receipt": updated.values["commands"][command["command_id"]],
        }
