"""Compare local checkpoint forks over one deterministic approval graph."""

import argparse
import asyncio
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import asdict
from importlib.metadata import version
from pathlib import Path
from typing import TypedDict

from .recovery_comparison.fixture import ApprovalMismatch, digest, encode

SEED = "price-confirmed"


class Ledger:
    def __init__(self, directory):
        self.path = directory / "business.sqlite"
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS calls (kind TEXT, variant TEXT)")

    def record(self, kind, variant):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT INTO calls VALUES (?, ?)", (kind, variant))

    def evidence(self):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute("SELECT kind, variant FROM calls ORDER BY rowid").fetchall()


def write(ledger, seed, variant):
    assert seed == SEED and variant in {"source", "branch"}
    ledger.record("write", variant)
    return {"seed": seed, "variant": variant}


async def relf_step(directory, ledger, request):
    import relf_agent as r
    from relf_agent.errors import ValidationError

    tools = r.ToolRegistry()

    @tools.tool(effect="read_only")
    async def prepare():
        ledger.record("read", "source")
        return SEED

    @tools.tool(effect="idempotent_write", requires_approval=True)
    async def release(seed: str, variant: str):
        return write(ledger, seed, variant)

    definition = r.GraphWorkflowSpec(
        "order",
        [
            r.GraphNode("prepare", tool="prepare", input=r.Literal({})),
            r.GraphNode(
                "release",
                tool="release",
                depends_on=("prepare",),
                input=r.InputMap(
                    {"seed": r.ValueRef("prepare"), "variant": r.ValueRef(path=("variant",))}
                ),
            ),
        ],
        output=r.ValueRef("release"),
    )
    engine = r.LocalEngine(r.SQLiteStore(directory / "runtime.sqlite"), providers={}, tools=tools)
    async with r.Runtime(engine, owned=True) as runtime:
        phase = request["phase"]
        if phase == "start":
            run = await runtime.create_agent(definition).submit(
                {"variant": "source"}, command_id="prepare-source"
            )
        else:
            run = await runtime.aattach(r.RunRef.from_dict(request["ref"]))
        if phase == "fork":
            await run.node_checkpoint("prepare")
            run = await run.fork_from_checkpoint(
                "prepare", command_id="branch", input={"variant": "branch"}, budget=8
            )
        receipt = None
        if phase == "decide":
            decision = request["decision"]
            try:
                receipt = await run.approve(
                    decision["action_id"],
                    decision["digest"],
                    command_id=decision["command_id"],
                    approved=decision["approved"],
                )
            except ValidationError as exc:
                raise ApprovalMismatch from exc
        snapshot = (await run.wait(wait_timeout=10)).snapshot
        pending = await run.pending()
        approval = {key: pending[0][key] for key in ("action_id", "digest")} if pending else None
        return {
            "ref": run.ref.to_dict(),
            "state": "rejected"
            if snapshot.error == {"code": "approval_rejected"}
            else snapshot.state,
            "result": snapshot.result,
            "approval": approval,
            "receipt": None if receipt is None else asdict(receipt),
        }


class GraphState(TypedDict, total=False):
    seed: str
    variant: str
    decision: dict
    result: dict


def langgraph_step(directory, ledger, request):
    from langgraph.checkpoint.sqlite import SqliteSaver
    from langgraph.graph import END, START, StateGraph
    from langgraph.types import Command, interrupt

    def prepare(state):
        ledger.record("read", "source")
        return {"seed": SEED}

    def approve(state):
        return {"decision": interrupt(digest([state["seed"], state["variant"]]))}

    def release(state):
        return {"result": write(ledger, state["seed"], state["variant"])}

    def route(state):
        return "release" if state["decision"]["approved"] else END

    builder = StateGraph(GraphState)
    builder.add_node("prepare", prepare).add_node("approve", approve).add_node("release", release)
    builder.add_edge(START, "prepare").add_edge("prepare", "approve")
    builder.add_conditional_edges("approve", route, ["release", END]).add_edge("release", END)
    thread = {"configurable": {"thread_id": "order"}}

    with SqliteSaver.from_conn_string(str(directory / "runtime.sqlite")) as saver:
        graph = builder.compile(checkpointer=saver)
        phase = request["phase"]
        if phase == "start":
            graph.invoke({"variant": "source"}, thread, durability="sync")
            snapshot = graph.get_state(thread)
        else:
            snapshot = graph.get_state(request["ref"])
        if phase == "fork":
            source = snapshot
            while source.next != ("approve",):
                assert source.parent_config
                source = graph.get_state(source.parent_config)
            assert source.values["variant"] == "source" and source.values["seed"] == SEED
            fork = graph.update_state(source.config, {"variant": "branch"}, as_node="prepare")
            graph.invoke(None, fork, durability="sync")
            snapshot = graph.get_state(thread)
        receipt = None
        approval = interrupt_approval(snapshot)
        if phase == "decide":
            decision = request["decision"]
            recorded = snapshot.values.get("decision")
            if recorded is None:
                if approval is None or any(
                    decision[key] != value for key, value in approval.items()
                ):
                    raise ApprovalMismatch
                graph.invoke(Command(resume=decision), snapshot.config, durability="sync")
                snapshot = graph.get_state(thread)
                approval = interrupt_approval(snapshot)
            elif recorded != decision:
                raise ApprovalMismatch
            receipt = snapshot.values["decision"]
        state = "waiting_approval" if approval else "succeeded"
        if snapshot.values.get("decision", {}).get("approved") is False:
            state = "rejected"
        return {
            "ref": snapshot.config,
            "state": state,
            "result": snapshot.values.get("result"),
            "approval": approval,
            "receipt": receipt,
        }


def interrupt_approval(snapshot):
    if not snapshot.interrupts:
        return None
    [item] = snapshot.interrupts
    return {"action_id": item.id, "digest": item.value}


def invoke(directory, framework, label, **request):
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "evals.checkpoint_fork_comparison",
            "--worker",
            framework,
            str(directory),
        ],
        input=encode(request),
        text=True,
        capture_output=True,
        timeout=30,
        check=False,
        env={
            **os.environ,
            "LANGGRAPH_STRICT_MSGPACK": "true",
            "LANGSMITH_TRACING": "false",
            "LANGCHAIN_TRACING_V2": "false",
        },
    )
    (directory / f"{label}.json").write_text(
        encode(
            {
                "input": request,
                "exit": result.returncode,
                "out": result.stdout,
                "err": result.stderr,
            }
        )
        + "\n"
    )
    if result.returncode:
        raise AssertionError(f"{framework} {label} failed with exit {result.returncode}")
    return json.loads(result.stdout)


def scenario(directory, framework, approved):
    directory.mkdir()
    ledger = Ledger(directory)
    opening = invoke(directory, framework, "01-source-paused", phase="start")
    assert opening["state"] == "waiting_approval"
    original_decision = {**opening["approval"], "command_id": "source-decision", "approved": True}
    source = invoke(
        directory,
        framework,
        "02-source-finished",
        phase="decide",
        ref=opening["ref"],
        decision=original_decision,
    )
    assert source["state"] == "succeeded" and source["result"] == {
        "seed": SEED,
        "variant": "source",
    }
    expected_calls = [("read", "source"), ("write", "source")]
    branch = invoke(directory, framework, "03-fork", phase="fork", ref=source["ref"])
    assert branch["ref"] != source["ref"] and branch["state"] == "waiting_approval"
    assert branch["approval"]["action_id"] != opening["approval"]["action_id"]
    assert branch["approval"]["digest"] != opening["approval"]["digest"]
    assert ledger.evidence() == expected_calls
    repeated = invoke(directory, framework, "03-repeat-fork", phase="fork", ref=source["ref"])
    reused = repeated["ref"] == branch["ref"]
    if framework == "relf":
        assert reused and repeated == branch
    else:
        assert not reused and repeated["state"] == "waiting_approval"
    assert ledger.evidence() == expected_calls
    reopened = invoke(directory, framework, "04-reopen", phase="observe", ref=branch["ref"])
    assert reopened == branch
    wrongly_routed = {**original_decision, "command_id": "wrong-target"}
    refusal = invoke(
        directory,
        framework,
        "05-reject-source-approval",
        phase="decide",
        ref=branch["ref"],
        decision=wrongly_routed,
    )
    assert refusal == {"state": "approval_mismatch"} and ledger.evidence() == expected_calls
    decision = {**branch["approval"], "command_id": "branch-decision", "approved": approved}
    finished = invoke(
        directory,
        framework,
        "06-branch-finished",
        phase="decide",
        ref=branch["ref"],
        decision=decision,
    )
    assert finished["state"] == ("succeeded" if approved else "rejected")
    assert finished["result"] == ({"seed": SEED, "variant": "branch"} if approved else None)
    assert finished["receipt"]
    assert (
        invoke(
            directory,
            framework,
            "07-repeat-decision",
            phase="decide",
            ref=finished["ref"],
            decision=decision,
        )
        == finished
    )
    original = invoke(directory, framework, "08-observe-source", phase="observe", ref=source["ref"])
    assert original["state"] == "succeeded" and original["result"] == source["result"]
    assert original["ref"] == source["ref"]
    if approved:
        expected_calls.append(("write", "branch"))
    assert ledger.evidence() == expected_calls
    return {
        "framework": framework,
        "approved": approved,
        "terminal": finished["state"],
        "duplicate_fork_reused": reused,
        "calls": expected_calls,
    }


def main():
    if not __debug__:
        raise RuntimeError("The comparison requires Python assertions")
    if sys.argv[1:2] == ["--worker"]:
        framework, path = sys.argv[2:]
        directory, request = Path(path), json.load(sys.stdin)
        ledger = Ledger(directory)
        try:
            result = (
                asyncio.run(relf_step(directory, ledger, request))
                if framework == "relf"
                else langgraph_step(directory, ledger, request)
            )
        except ApprovalMismatch:
            result = {"state": "approval_mismatch"}
        print(encode(result))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, choices=range(1, 6), default=1)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True)
    rows = [
        scenario(output / f"{framework}-{name}-{repeat}", framework, approved)
        for framework in ("relf", "langgraph")
        for name, approved in (("approve", True), ("reject", False))
        for repeat in range(args.repetitions)
    ]
    report = {
        "packages": {
            name: version(name)
            for name in (
                "relf-agent",
                "langgraph",
                "langgraph-checkpoint",
                "langgraph-checkpoint-sqlite",
            )
        },
        "sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "passed": len(rows),
        "results": rows,
    }
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print(encode(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
