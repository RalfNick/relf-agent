"""Scoped A2A views and commands for original, adopted DAG plans."""

from dataclasses import asdict

from .dag_planning import DAGProposal
from .errors import ValidationError
from .messaging import _json, _text
from .task_controls import TaskControlBridge
from .types import CommandReceipt
from .workflow_plan_revision import decode_revision, validate_revision

EXTENSION = "urn:ralf:a2a:workflow-plan:v1"
READ_METHOD = "tasks/planRevision"
PATCH_METHOD = "tasks/patchPlan"


def revision_request(params):
    if type(params) is not dict or set(params) not in ({"id"}, {"id", "revision"}):
        raise ValidationError("Plan revision requires its Task ID and optional revision")
    _text(params["id"], "Plan revision Task ID")
    if "revision" in params:
        if params["revision"] is None:
            raise ValidationError("Omit the revision to query the current plan")
        validate_revision(params["revision"])
    return params


def patch_request(params):
    if type(params) is not dict or set(params) != {
        "id",
        "commandId",
        "expectedPlanRevision",
        "proposal",
    }:
        raise ValidationError("DAG patch requires Task ID, command, revision and proposal")
    _text(params["id"], "Plan patch Task ID")
    _text(params["commandId"], "Plan patch command ID")
    expected = params["expectedPlanRevision"]
    if expected is None:
        raise ValidationError("DAG patch requires the original plan revision")
    validate_revision(expected)
    _json(params)
    return DAGProposal.from_dict(params["proposal"])


def validate_revision_response(value, params):
    task_id = params["id"]
    if (
        type(value) is not dict
        or set(value) != {"taskId", "revision"}
        or value["taskId"] != task_id
    ):
        raise ValidationError("Plan revision belongs to another Task")
    if value["revision"] is None and "revision" not in params:
        return None
    observed = decode_revision(value["revision"])
    if observed.run_id != task_id or (
        "revision" in params and observed.revision != params["revision"]
    ):
        raise ValidationError("Plan revision differs from the requested Run or revision")
    return observed


def validate_patch_receipt(receipt, params):
    if not isinstance(receipt, CommandReceipt) or receipt.kind not in ("patch_plan", "patch"):
        raise ValidationError("Expected the original DAG patch receipt")
    TaskControlBridge._receipt(receipt, params["commandId"], receipt.kind, params["id"])
    outcome = receipt.outcome
    if (
        receipt.apply_state != "applied"
        or set(outcome) != {"state_revision", "plan_revision"}
        or type(outcome["state_revision"]) is not int
        or outcome["state_revision"] < 0
        or type(outcome["plan_revision"]) is not int
        or outcome["plan_revision"] != params["expectedPlanRevision"] + 1
    ):
        raise ValidationError("DAG patch receipt differs from the applied plan revision")


def validate_patch_response(value, params):
    if (
        type(value) is not dict
        or set(value) != {"kind", "taskId", "receipt"}
        or value["kind"] != "ralf.control-receipt"
        or value["taskId"] != params["id"]
        or type(value["receipt"]) is not dict
        or value["receipt"].keys() != CommandReceipt.__dataclass_fields__.keys()
    ):
        raise ValidationError("Invalid DAG patch response")
    validate_patch_receipt(CommandReceipt(**value["receipt"]), params)
    return value


async def read_revision(controls, params):
    revision_request(params)
    task_id = params["id"]
    revision = await controls.plan_revision(task_id, revision=params.get("revision"))
    result = {"taskId": task_id, "revision": None if revision is None else revision.to_dict()}
    validate_revision_response(result, params)
    return result


async def apply_patch(controls, params):
    proposal = patch_request(params)
    task_id = params["id"]
    controls.require_run_control("patch_plan")
    await controls.status(task_id)
    receipt = await controls.patch_plan(
        task_id,
        proposal,
        expected_plan_revision=params["expectedPlanRevision"],
        command_id=params["commandId"],
    )
    validate_patch_receipt(receipt, params)
    return {"kind": "ralf.control-receipt", "taskId": task_id, "receipt": asdict(receipt)}
