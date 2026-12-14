"""Use a synchronous intent checkpoint and a fresh, one-use dispatch permit."""

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from evals.recovery_comparison.fixture import OPERATION, ApprovalMismatch, digest
from evals.recovery_comparison.langgraph_workflow import THREAD, State

from .fixture import ConfirmationRejected


class GuardedState(State, total=False):
    intent: str
    confirmation: dict


def approval_for(operation):
    return {
        "action_id": digest({"thread": THREAD, "operation": operation}),
        "digest": digest(operation),
    }


def review(state):
    expected = approval_for(state["operation"])
    approval = interrupt(expected)
    if any(approval[key] != value for key, value in expected.items()):
        raise ApprovalMismatch
    return {"approval": approval}


def next_node(state):
    return "intent" if state["approval"]["approved"] else END


def view(snapshot):
    data = snapshot.values
    decision = approval_for(data["operation"])
    base = {"ref": THREAD, "result": data.get("result"), "action_id": decision["action_id"]}
    pending = [item.value for task in snapshot.tasks for item in task.interrupts]
    if pending:
        [item] = pending
        if item.get("kind") == "confirmation":
            return {**base, "state": "waiting_reconciliation", "action_status": "outcome_unknown"}
        return {**base, "state": "waiting_approval", "approval": item}
    if not snapshot.next:
        state = "succeeded" if data["approval"]["approved"] else "rejected"
        return {**base, "state": state}
    return {**base, "state": "running", "intent": data.get("intent")}


def step(directory, orders, phase, reference, command):
    permits = set()

    def record_intent(state):
        intent = state["approval"]["action_id"]
        permits.add(intent)
        return {"intent": intent}

    def release(state):
        intent = state["intent"]
        if intent in permits:
            permits.remove(intent)
            return {"result": orders.release(state["operation"])}
        confirmation = interrupt({"kind": "confirmation", "action_id": intent})
        if confirmation["action_id"] != intent:
            raise ConfirmationRejected
        return {"result": confirmation["result"], "confirmation": confirmation}

    builder = StateGraph(GuardedState)
    builder.add_node("review", review)
    builder.add_node("intent", record_intent)
    builder.add_node("release", release)
    builder.add_edge(START, "review")
    builder.add_conditional_edges("review", next_node, ["intent", END])
    builder.add_edge("intent", "release")
    builder.add_edge("release", END)
    config = {"configurable": {"thread_id": THREAD}}

    with SqliteSaver.from_conn_string(str(directory / "runtime.sqlite")) as saver:
        graph = builder.compile(checkpointer=saver)
        if phase == "prepare":
            graph.invoke({"operation": OPERATION}, config, durability="sync")
            return view(graph.get_state(config))
        if reference != THREAD:
            raise ValueError("Unknown assessment thread")
        snapshot = graph.get_state(config)
        current = view(snapshot)
        if phase == "observe":
            return current
        if phase == "approve":
            if current["state"] != "waiting_approval":
                raise ApprovalMismatch
            graph.invoke(Command(resume=command), config, durability="sync")
        if phase == "resume" and current["state"] == "running":
            graph.invoke(None, config, durability="sync")
        if phase == "confirm":
            recorded = snapshot.values.get("confirmation")
            if recorded is None:
                if (
                    current["state"] != "waiting_reconciliation"
                    or command["action_id"] != current["action_id"]
                ):
                    raise ConfirmationRejected
                graph.invoke(Command(resume=command), config, durability="sync")
            elif recorded != command:
                raise ConfirmationRejected
        final = graph.get_state(config)
        result = view(final)
        if phase == "confirm":
            result["confirmation_receipt"] = final.values["confirmation"]
        return result
