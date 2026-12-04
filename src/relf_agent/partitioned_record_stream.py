"""Bounded scheduling of independently declared record streams."""

from .capacity_rules import MAX_RUN_TREE
from .dag_planning import DAGNode, DAGProposal
from .errors import ValidationError
from .orchestration_types import DynamicWorkflowSpec, _identifier, _integer, _JsonValue
from .planning import PlanningRequest, Verification
from .record_stream import MEMBERS, PARTITIONED_KIND, POLICY_NAME, WINDOW, _cursor, _stream_input
from .types import _require_text, canonical
from .workflow import Literal

PARTITIONED_NAME = "partitioned-record-stream"


def _limits(members):
    if not isinstance(members, dict) or not 1 <= len(members) <= 32:
        raise ValidationError("Declare 1 to 32 named record stream partitions")
    worst_budget, tree_size = 0, 1
    for name, spec in members.items():
        _identifier(name)
        if (
            not isinstance(spec, dict)
            or spec.get("kind") != "dynamic"
            or spec.get("plan_mode") != "dag"
            or spec.get("planner") != POLICY_NAME
            or spec.get("verifier") != POLICY_NAME
        ):
            raise ValidationError("Each partition requires a RecordStreamPolicy workflow")
        roles = set(spec["members"])
        if roles == {WINDOW}:
            tree_size += 1 + spec["max_steps"] * (1 + spec["members"][WINDOW]["max_steps"])
        elif roles == set(MEMBERS):
            tree_size += 1 + spec["max_steps"]
        else:
            raise ValidationError("Each partition requires a RecordStreamPolicy workflow")
        worst_budget = max(worst_budget, spec["max_steps"] * spec["child_budget"])
    if tree_size > MAX_RUN_TREE:
        raise ValidationError("Record stream partitions exceed the finite Run tree allowance")
    return worst_budget


def validate_partition_definition(policy, definition):
    members = definition["members"]
    worst_budget = _limits(members)
    concurrency = policy.get("max_concurrency")
    _integer(concurrency, "Record stream partition concurrency", 1, 32)
    if (
        definition.get("max_steps") != len(members)
        or definition.get("max_revisions") != 1
        or definition.get("max_concurrency") != min(len(members), concurrency)
        or definition.get("child_budget") != worst_budget
    ):
        raise ValidationError("Record stream partitions require their fixed original limits")


class PartitionedRecordStreamPolicy(_JsonValue):
    def __init__(self, *, max_concurrency=4, version="1"):
        _integer(max_concurrency, "Record stream partition concurrency", 1, 32)
        _require_text(version, "Partitioned record stream version")
        self._data_json = canonical(
            {"kind": PARTITIONED_KIND, "version": version, "max_concurrency": max_concurrency}
        )

    @property
    def identity(self):
        return self.to_dict()

    def workflow(self, name, partitions):
        """Bind each named partition to its original versioned stream definition."""
        if not isinstance(partitions, dict) or any(
            not isinstance(spec, DynamicWorkflowSpec) for spec in partitions.values()
        ):
            raise ValidationError("Partitions require named record stream workflows")
        budget = _limits({key: spec.to_dict() for key, spec in partitions.items()})
        return DynamicWorkflowSpec(
            name,
            partitions,
            planner=PARTITIONED_NAME,
            verifier=PARTITIONED_NAME,
            plan_mode="dag",
            max_revisions=1,
            max_steps=len(partitions),
            child_budget=budget,
            max_concurrency=min(self.max_concurrency, len(partitions)),
        )

    def _selected(self, request):
        if (
            not isinstance(request, PlanningRequest)
            or type(request.revision) is not int
            or request.revision != 0
        ):
            raise ValidationError("Partitioned record streams require one fixed DAG revision")
        task, members = request.task, request.members
        if not isinstance(task, dict) or set(task) - {"partitions"}:
            raise ValidationError("Partitioned input accepts a mapping of partition inputs")
        selected = task.get("partitions", {name: {} for name in members})
        if not isinstance(selected, dict) or not selected or set(selected) - set(members):
            raise ValidationError("Select one or more registered record stream partitions")
        for input in selected.values():
            _stream_input(input)
        return selected

    async def plan(self, request, caller):
        selected = self._selected(request)
        if request.results:
            raise ValidationError("Partitioned plan requires its original empty result set")
        return DAGProposal(
            [DAGNode(name, name, input=Literal(input)) for name, input in sorted(selected.items())]
        )

    def verify(self, request):
        selected = self._selected(request)
        checkpoints = {}
        for evidence in request.results:
            if (
                not isinstance(evidence, dict)
                or set(evidence) != {"id", "member", "result"}
                or not isinstance(evidence["member"], str)
                or evidence["member"] not in selected
                or evidence["member"] in checkpoints
            ):
                raise ValidationError("Record stream requires one settled result per partition")
            result = evidence["result"]
            if (
                not isinstance(result, dict)
                or set(result)
                not in (
                    {"pages", "records", "closed", "next_cursor"},
                    {"windows", "pages", "records", "closed", "next_cursor"},
                )
                or type(result["closed"]) is not bool
                or result["closed"] != (_cursor(result["next_cursor"]) is None)
            ):
                raise ValidationError("Record stream partition result is not a cursor checkpoint")
            _integer(result["pages"], "Partition pages", 1, 512)
            _integer(result["records"], "Partition records", 0, MAX_RUN_TREE - 1)
            if "windows" in result:
                _integer(result["windows"], "Partition windows", 1, 32)
            checkpoints[evidence["member"]] = result
        if checkpoints.keys() != selected.keys():
            raise ValidationError("Partitioned stream requires all selected checkpoints")
        return Verification(
            "succeeded",
            {
                "closed": all(checkpoint["closed"] for checkpoint in checkpoints.values()),
                "pages": sum(checkpoint["pages"] for checkpoint in checkpoints.values()),
                "records": sum(checkpoint["records"] for checkpoint in checkpoints.values()),
                "partitions": checkpoints,
            },
        )
