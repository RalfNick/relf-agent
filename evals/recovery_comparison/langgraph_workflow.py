"""LangGraph sync checkpoints, with application approval and receipt guards."""

from typing import TypedDict

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from .fixture import OPERATION, ApprovalMismatch, digest

THREAD = "release-order"


class State(TypedDict, total=False):
    operation: dict
    approval: dict
    result: dict


def approve(state):
    expected = {"action_id": "release", "digest": digest(state["operation"])}
    command = interrupt(expected)
    if any(command[key] != value for key, value in expected.items()):
        raise ApprovalMismatch
    return {"approval": command}


def next_node(state):
    return "release" if state["approval"]["approved"] else END


def observe(snapshot):
    values = snapshot.values
    view = {"ref": THREAD, "result": values.get("result")}
    interrupts = [item.value for task in snapshot.tasks for item in task.interrupts]
    if interrupts:
        [approval] = interrupts
        return {**view, "state": "waiting_approval", "approval": approval}
    if not values["approval"]["approved"]:
        return {**view, "state": "rejected"}
    return {**view, "state": "running" if snapshot.next else "succeeded"}


def step(directory, ledger, phase, reference, command, *, crash, probe_receipt):
    def release(state):
        operation = state["operation"]
        receipt = ledger.lookup(operation) if probe_receipt else None
        if receipt is None:
            receipt = ledger.write(operation, crash=crash)
        return {"result": receipt}

    builder = StateGraph(State)
    builder.add_node("approve", approve)
    builder.add_node("release", release)
    builder.add_edge(START, "approve")
    builder.add_conditional_edges("approve", next_node, ["release", END])
    builder.add_edge("release", END)
    config = {"configurable": {"thread_id": THREAD}}

    with SqliteSaver.from_conn_string(str(directory / "runtime.sqlite")) as checkpointer:
        graph = builder.compile(checkpointer=checkpointer)
        if phase == "prepare":
            graph.invoke({"operation": OPERATION}, config, durability="sync")
            return observe(graph.get_state(config))
        if reference != THREAD:
            raise ValueError("Unknown assessment thread")
        snapshot = graph.get_state(config)
        view = observe(snapshot)
        if phase == "observe":
            return view

        recorded = snapshot.values.get("approval")
        if recorded is None:
            if any(command[key] != value for key, value in view["approval"].items()):
                raise ApprovalMismatch
            graph.invoke(Command(resume=command), config, durability="sync")
        elif recorded != command:
            raise ApprovalMismatch
        elif snapshot.next:
            # The synchronous checkpoint includes the accepted approval. Resume
            # the pending write node without sending another human response.
            graph.invoke(None, config, durability="sync")
        done = graph.get_state(config)
        return {**observe(done), "approval_receipt": done.values["approval"]}
