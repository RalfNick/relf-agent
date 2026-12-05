"""Pure History-owned Session admission; business Actions remain in Run History."""

import copy

from .agent_run import RunRef
from .errors import AuthorizationDenied, DefinitionMismatch, IdempotencyConflict, ValidationError
from .session_types import SessionKey, SessionRef, TurnAdmission, integer
from .types import Scope, canonical, credits, digest

SESSION_WORKFLOW = "ralf.temporal.sessions.v1"
SESSION_ACTIVITY = "ralf.temporal.session-control.v1"
CAPACITY = 4096
HISTORY_CHARS = 262144
HISTORY_ADMISSION_BYTES = 40 * 1024 * 1024
TERMINAL = {"succeeded", "failed", "cancelled"}


def detached(value):
    import json

    return json.loads(canonical(value))


def command_identity(request):
    identity = detached(request)
    if identity.get("kind") in {"open", "rebind"}:
        # The caller's declaration identifies the command independently of release resolution.
        identity["binding"] = {"request": identity["binding"]["request"]}
    return identity


def resource_id(namespace_id):
    if type(namespace_id) is not str or not namespace_id.strip() or len(namespace_id) > 256:
        raise ValidationError("Sessions require their actual Temporal namespace UUID")
    return digest(["temporal-history-session-resource-v1", namespace_id])


def locator(namespace_id):
    return "temporal-session-" + resource_id(namespace_id)


def workflow_id(key):
    return "ralf-temporal-session-" + key.key_id


def validate_protocol(manifest):
    if "session_protocol" in manifest and (
        type(manifest["session_protocol"]) is not int
        or manifest["session_protocol"] != 1
        or manifest.get("dispatch_admission") != "history-1"
    ):
        raise DefinitionMismatch("Unsupported Temporal Session protocol")
    from .vision import DEPLOYMENT_SESSION_VISION_PROTOCOL, SESSION_WORKFLOW_VISION_PROTOCOL

    if DEPLOYMENT_SESSION_VISION_PROTOCOL in manifest and (
        type(manifest[DEPLOYMENT_SESSION_VISION_PROTOCOL]) is not int
        or manifest[DEPLOYMENT_SESSION_VISION_PROTOCOL] != 1
        or manifest.get("session_deployment_protocol") != 1
    ):
        raise DefinitionMismatch("Unsupported Temporal deployment image Turn protocol")

    if SESSION_WORKFLOW_VISION_PROTOCOL in manifest and (
        type(manifest[SESSION_WORKFLOW_VISION_PROTOCOL]) is not int
        or manifest[SESSION_WORKFLOW_VISION_PROTOCOL] != 1
        or manifest.get("session_protocol") != 1
    ):
        raise DefinitionMismatch("Unsupported Temporal Workflow image Turn protocol")


def validate_history(request, manifest, scope=None):
    from .temporal_session_model_history import validate_native_request

    validate_native_request(request, manifest)
    from .temporal_native_session_fork import NATIVE_RECALL

    lineage = request.get("session_lineage")
    if type(lineage) is dict and NATIVE_RECALL in lineage:
        from .temporal_session_tree import validate_lineage

        if "definition" in request:
            native = request.get("session_native_history")
            if native is None:
                raise DefinitionMismatch("Native checkpoint recall requires its original Turn")
            declaration = request
        else:
            declaration = request.get("session_declaration")
            if type(declaration) is not dict:
                raise DefinitionMismatch(
                    "Native checkpoint recall requires its original declaration"
                )
            declaration = {**declaration, "session_lineage": lineage}
        if scope is None:
            key = SessionRef.from_dict(lineage["root_turn"]["session_ref"]).key
            scope = {"workspace": key.workspace, "principal": key.principal}
        validate_lineage(declaration, manifest, scope)
    if not any(k in request for k in ("session_history", "session_turn", "session_observer")):
        return
    if manifest.get("session_protocol") != 1:
        raise DefinitionMismatch("Session History requires its original published protocol")
    history = request.get("session_history")
    if type(history) is not list or len(history) > 128 or len(canonical(history)) > HISTORY_CHARS:
        raise ValidationError("Session History exceeds its bounded allowance")
    for i, message in enumerate(history):
        if (
            type(message) is not dict
            or set(message) != {"role", "content"}
            or message["role"] != ("user" if i % 2 == 0 else "assistant")
            or type(message["content"]) is not str
        ):
            raise ValidationError("Session History requires complete plain conversation pairs")
    if len(history) % 2:
        raise ValidationError("Session History contains an incomplete Turn")
    turn = request.get("session_turn")
    if turn is not None:
        if type(turn) is not dict or set(turn) != {
            "session_ref",
            "turn_id",
            "turn_seq",
            "coordinator_id",
        }:
            raise ValidationError("Session Turn requires exact original identity fields")
        ref = SessionRef.from_dict(turn["session_ref"])
        integer(turn["turn_seq"])
        if scope is not None and (ref.key.workspace, ref.key.principal) != (
            scope["workspace"],
            scope["principal"],
        ):
            raise AuthorizationDenied("Session Turn belongs to another trusted Scope")
        if (
            turn["coordinator_id"] != workflow_id(ref.key)
            or type(turn["turn_id"]) is not str
            or not turn["turn_id"].strip()
        ):
            raise ValidationError("Session Turn differs from its original coordinator")
    observer = request.get("session_observer")
    if observer is not None and (
        type(observer) is not dict
        or set(observer) != {"coordinator_id"}
        or type(observer["coordinator_id"]) is not str
        or not observer["coordinator_id"].startswith("ralf-temporal-session-")
        or len(observer["coordinator_id"]) != len("ralf-temporal-session-") + 64
        or any(c not in "0123456789abcdef" for c in observer["coordinator_id"][-64:])
    ):
        raise ValidationError("Session observer requires a stable coordinator identity")


def quiet(proof):
    flow, budget, snapshot = proof["workflow"], proof["budget"], proof["snapshot"]
    if (
        flow.get("backend") not in {"temporal", "temporal-parent"}
        or any(
            type(flow.get(name)) is not bool
            for name in (
                "quiescent",
                "remote_stop_confirmed",
                "unknown_remote_execution",
                "reconciliation_pending",
                "evidence_ack_pending",
            )
        )
        or any(
            type(budget.get(name)) is not int or budget[name] < 0
            for name in ("reserved", "unknown")
        )
        or type(flow.get("deferred_evidence_acks", 0)) is not int
        or flow.get("deferred_evidence_acks", 0) < 0
    ):
        raise ValidationError("Session completion requires typed execution evidence")
    return (
        snapshot["state"] in TERMINAL
        and flow["quiescent"]
        and flow["remote_stop_confirmed"]
        and budget["reserved"] == budget["unknown"] == 0
        and not flow["unknown_remote_execution"]
        and not flow["reconciliation_pending"]
        and not flow["evidence_ack_pending"]
        and not flow.get("deferred_evidence_acks", 0)
    )


def legacy_history_selected(request, manifest):
    from .binding_paths import agent_paths
    from .binding_types import AgentBindingDescriptor
    from .temporal_bindings import effective_manifest

    return any(
        effective_manifest(
            manifest,
            request.get("agent_bindings", {}).get(path, AgentBindingDescriptor().to_dict()),
        ).get("model_history_protocol")
        != 2
        for path in agent_paths(request["definition"])
    )


def manifest_native(request):
    return "model_history_frame" in request


def context_evidence(request):
    """Conversation is evidence beside Knowledge/Facts, not the current task."""
    if "session_history" not in request:
        return {}
    if manifest_native(request):
        return {"session_references": []}
    from .temporal_member_session_fork import references as member_references

    history = request["session_history"]
    private = member_references(request)
    if (
        request.get("session_lineage", {}).get("links")
        and request.get("session_root_snapshot") is not None
    ):
        from .session_types import SessionRef
        from .temporal_session_tree import validate_root_snapshot

        lineage = request["session_lineage"]
        ref = SessionRef.from_dict(lineage["root_turn"]["session_ref"])
        declaration = request.get("session_declaration", request)
        validate_root_snapshot(
            {
                **declaration,
                "session_lineage": lineage,
                "session_root_snapshot": request["session_root_snapshot"],
            },
            lineage["root_binding"]["manifest"],
            {"workspace": ref.key.workspace, "principal": ref.key.principal},
        )
        from .temporal_external_session_fork import ROOT_RECALL
        from .temporal_external_session_fork import references as inherited_references

        source = request["session_root_snapshot"]["session_data"]
        references = inherited_references(lineage.get(ROOT_RECALL, []))
        if source["page"]["items"]:
            references.append(
                {
                    "key": "session:root-data:" + digest([source["scope"], source["address"]]),
                    "version": source["revision"],
                    "session": detached(source["page"]["items"]),
                    "source_digest": digest(source),
                }
            )
        return {
            "session_references": [*references, *private],
            "session_projection": {
                "history_digest": digest(history),
                "root_snapshot_digest": digest(request["session_root_snapshot"]),
                "lineage_digest": digest(lineage),
            },
        }
    if "session_data_binding" in request:
        return {
            "session_references": [],
            "session_projection": {
                "history_digest": digest(history),
                "binding_digest": digest(request["session_data_binding"]),
            },
        }
    conversation = (
        [
            {
                "key": "session:history",
                "version": 1,
                "session": detached(history),
                "source_digest": digest(history),
            },
        ]
        if history
        else []
    )
    return {"session_references": [*conversation, *private]}


def validate_context_evidence(snapshot, request):
    expected = context_evidence(request)
    if any(snapshot.get(k) != v for k, v in expected.items()):
        raise DefinitionMismatch("Session context changed original Conversation evidence")


def validate_binding(binding, scope, *, fresh_handoffs=False):
    from .temporal_bindings import validate_bindings
    from .temporal_state import validate_manifest, validate_request

    if type(binding) is not dict or set(binding) != {
        "request",
        "manifest",
        "task_queue",
        "activity_timeout",
    }:
        raise ValidationError("Session binding requires exact execution identity fields")
    manifest = validate_manifest(binding["manifest"])
    if manifest.get("session_protocol") != 1:
        raise DefinitionMismatch("Session binding requires its original protocol")
    if any(
        field in binding["request"]
        for field in (
            "session_turn",
            "session_history",
            "deadline_at",
            "session_observer",
            "session_lineage",
            "session_checkpoint_fork",
            "vision_images",
        )
    ):
        raise ValidationError("Session binding cannot import another Turn")
    validate_request(
        binding["request"], manifest, fresh_handoffs=fresh_handoffs, session_binding=True
    )
    validate_bindings(binding["request"], manifest, scope)
    from .temporal_bindings import selected_session_data

    if selected_session_data(binding["request"], manifest):
        if "session_save_protocol" not in manifest:
            raise ValidationError("Temporal external Session completion writes are not implemented")
        from .temporal_session_identity import selected_source

        selected_source(binding["request"], manifest)
    if type(binding["task_queue"]) is not str or not binding["task_queue"].strip():
        raise ValidationError("Session requires its fixed worker queue")
    timeout = binding["activity_timeout"]
    if type(timeout) not in (int, float) or not 0 < timeout <= 86400:
        raise ValidationError("Session requires bounded positive Activity timeout")


class TemporalSessionState:
    """One bounded Session. No clocks, I/O, provider calls or lock leases."""

    def __init__(self, accepted, *, deployment_context=None):
        accepted = detached(accepted)
        self.scope = accepted["scope"]
        Scope(**self.scope)
        self.namespace_id = accepted["namespace_id"]
        self.binding = {
            k: accepted[k] for k in ("request", "manifest", "task_queue", "activity_timeout")
        }
        validate_binding(self.binding, self.scope)
        from .temporal_session_deployment_state import selected

        self.deployment_context = None
        self.deployment_turns = {}
        if selected(self.binding["manifest"]):
            from .temporal_deployment_admission import _exact, _namespace, _text

            _exact(deployment_context, {"namespace", "coordinator_execution_epoch"})
            _namespace(deployment_context["namespace"])
            _text(deployment_context["coordinator_execution_epoch"])
            if deployment_context["namespace"]["id"] != self.namespace_id:
                raise DefinitionMismatch("Session deployment context changed namespace resource")
            self.deployment_context = detached(deployment_context)
        elif deployment_context is not None:
            raise DefinitionMismatch("Legacy Session cannot select deployment lifecycle")
        from .temporal_session_identity import data_resource_id, selected_namespace, selected_source

        self.data_source = selected_source(self.binding["request"], self.binding["manifest"])
        self.key = SessionKey(
            **self.scope,
            resource_id=data_resource_id(self.namespace_id, self.data_source),
            namespace=selected_namespace(self.data_source, accepted["session_namespace"]),
            session_id=accepted["session_id"],
        )
        self.coordination_ref = digest(
            ["temporal-session-coordination-v1", self.key.resource_id, self.scope]
        )
        self.binding_revision = 1
        self.binding_history = {1: detached(self.binding)}
        self.receipts, self.identities, self.records = {}, {}, []
        self.command_refs = {}
        self.history, self.active, self.error = [], None, None
        self.history_skip_turn_id = None
        self.native_history = {}
        self.started_runs = set()
        self.command(
            {
                "kind": "open",
                "scope": self.scope,
                "command_id": accepted["command_id"],
                "binding": self.binding,
            }
        )

    @property
    def ref(self):
        return SessionRef(
            self.key, self.coordination_ref, self.binding_revision, digest(self.binding)
        )

    def _check_ref(self, value):
        ref = SessionRef.from_dict(value)
        if (ref.key.workspace, ref.key.principal) != (self.key.workspace, self.key.principal):
            raise AuthorizationDenied("Session reference belongs to another trusted Scope")
        if ref.key != self.key or ref.coordination_ref != self.coordination_ref:
            raise DefinitionMismatch("Session reference belongs to another resource or authority")
        return ref == self.ref

    def _receipt(self, command, kind, outcome, *, rejected=False):
        return {
            "command_id": command,
            "kind": "session_" + kind,
            "run_id": None,
            "record_state": "durably_recorded",
            "apply_state": "rejected" if rejected else "applied",
            "outcome": detached(outcome),
        }

    def command(
        self, request, *, checkpoint=None, composite_deadline=False, deployment_deadline=False
    ):
        from .temporal_absolute_deadlines import PUBLIC_MARKER, validate_turn_command
        from .temporal_absolute_deadlines import TURN_COMMAND as DEADLINE_TURN_COMMAND
        from .temporal_absolute_deadlines import validate as validate_deadline_run
        from .vision import VISION_TURN_COMMAND, admit_turn_images, turn_input_digest

        request = detached(request)
        if request.get("scope") != self.scope:
            raise AuthorizationDenied("Session command belongs to another trusted Scope")
        command, kind = request.get("command_id"), request.get("kind")
        if type(command) is not str or not command.strip() or len(command) > 1024:
            raise ValidationError("Session command requires a bounded stable ID")
        if kind not in {
            "open",
            "submit",
            "rebind",
            "skip_history",
            VISION_TURN_COMMAND,
            DEADLINE_TURN_COMMAND,
        }:
            raise ValidationError("Unsupported Session command")
        deadline_turn = kind == DEADLINE_TURN_COMMAND or deployment_deadline
        if deadline_turn:
            if deployment_deadline:
                if self.deployment_context is None or kind != "submit" or checkpoint is not None:
                    raise ValidationError(
                        "Turn deadline requires original public Session admission"
                    )
            elif self.deployment_context is not None:
                raise ValidationError("Absolute Turn deadline requires scoped Session History")
            validate_turn_command(request)
        elif "deadline_at" in request:
            raise ValidationError("Use the dedicated Session deadline Update")
        image_turn = kind == VISION_TURN_COMMAND or "vision_images" in request
        if (
            not deadline_turn
            and image_turn
            and (
                kind != ("submit" if self.deployment_context is not None else VISION_TURN_COMMAND)
                or set(request)
                != {
                    "kind",
                    "scope",
                    "command_id",
                    "session_ref",
                    "input",
                    "vision_images",
                    "budget",
                }
            )
        ):
            raise ValidationError("Image Turn requires its exact Session command")
        if kind == "skip_history" and (
            self.deployment_context is not None
            or set(request) != {"kind", "scope", "command_id", "session_ref", "turn_id"}
            or type(request["turn_id"]) is not str
            or not 1 <= len(request["turn_id"]) <= 1024
        ):
            raise ValidationError("History skip requires an original ordinary Session Turn")
        fingerprint = digest(command_identity(request))
        if command in self.identities:
            if self.identities[command] != fingerprint:
                raise IdempotencyConflict("Session command ID identifies different content")
            return detached(self.receipts[command])
        if len(self.receipts) >= CAPACITY:
            raise ValidationError("Session command capacity exhausted")
        if kind == "open":
            outcome = {"session_ref": self.ref.to_dict()}
            if request["binding"] != self.binding:
                outcome["error"] = "session_binding_mismatch"
        else:
            current = self._check_ref(request["session_ref"])
            outcome = {}
            if not current:
                outcome["error"] = "session_binding_mismatch"
            elif kind == "skip_history":
                turn_id = request["turn_id"]
                if self.active is None or self.history_skip_turn_id != turn_id:
                    raise ValidationError("Turn History has no confirmed capacity refusal")
                outcome = {
                    "turn_id": turn_id,
                    "run": self.active["turn"]["run"],
                    "reason": "session_history_capacity",
                }
                self.active = self.error = self.history_skip_turn_id = None
            elif self.active is not None:
                outcome.update(error="session_busy", active_run=self.active["turn"]["run"])
            elif kind == "rebind":
                integer(request["expected_binding_revision"])
                if request["expected_binding_revision"] != self.binding_revision:
                    outcome["error"] = "session_binding_mismatch"
                else:
                    binding = request["binding"]
                    validate_binding(binding, self.scope)
                    from .temporal_session_deployment_state import selected

                    if selected(binding["manifest"]) != (self.deployment_context is not None) or (
                        self.deployment_context is not None
                        and binding["manifest"]["deployment_admission_protocol"]["policy"]
                        != self.binding["manifest"]["deployment_admission_protocol"]["policy"]
                    ):
                        raise DefinitionMismatch(
                            "Idle rebind cannot replace Session deployment authority"
                        )
                    from .temporal_session_identity import data_resource_id, selected_source

                    source = selected_source(binding["request"], binding["manifest"])
                    if (
                        data_resource_id(self.namespace_id, source) != self.key.resource_id
                        or (source is not None and source["namespace"] != self.key.namespace)
                        or (
                            source is not None
                            and self.data_source is not None
                            and source["physical"] != self.data_source["physical"]
                        )
                    ):
                        raise DefinitionMismatch(
                            "Idle rebind cannot migrate the actual Session dataset"
                        )
                    self.binding, self.binding_revision = (
                        detached(binding),
                        self.binding_revision + 1,
                    )
                    self.binding_history[self.binding_revision] = detached(self.binding)
                    outcome["session_ref"] = self.ref.to_dict()
            else:
                credits(request["budget"])
                if len(canonical(request["input"])) > HISTORY_CHARS // 2:
                    raise ValidationError("Session input exceeds its conversation allowance")
                from .temporal_bindings import request_release_digest

                input_fields = {"input": request["input"]}
                if image_turn:
                    input_fields = admit_turn_images(
                        request,
                        self.binding["request"]["definition"],
                        manifest=self.binding["manifest"],
                    )
                from .schema_validation import validate_workflow_input

                validate_workflow_input(
                    self.binding["request"]["definition"], input_fields["input"]
                )
                seq = len(self.records) + 1
                turn_id = "ralf-turn-" + digest([self.key.to_dict(), command])
                run_command = "ralf-session-run:" + digest([self.key.to_dict(), command])
                run_id = "ralf-temporal-" + digest([self.scope, run_command])
                if self.deployment_context is not None:
                    from .temporal_deployment_admission import root_run_id

                    run_id = root_run_id(
                        self.binding["manifest"]["deployment_admission_protocol"]["policy"][
                            "deployment_id"
                        ],
                        self.scope,
                        run_command,
                    )
                run_request = {
                    **self.binding["request"],
                    **input_fields,
                    "budget": request["budget"],
                    "session_history": detached(self.history),
                    "session_turn": {
                        "session_ref": self.ref.to_dict(),
                        "turn_id": turn_id,
                        "turn_seq": seq,
                        "coordinator_id": workflow_id(self.key),
                    },
                }
                if checkpoint is not None:
                    run_request["session_checkpoint_fork"] = detached(checkpoint)
                if self.binding["manifest"].get("model_history_protocol") == 2:
                    from .temporal_session_model_history import publication

                    native = {
                        "version": 1,
                        "session_ref": self.ref.to_dict(),
                        "turn_id": turn_id,
                        "turn_seq": seq,
                        "root_run_id": run_id,
                        "path": [],
                        # Publication replaces the owned bundle. The start
                        # intent detaches it before leaving this state.
                        "published": self.native_history,
                    }
                    native["publication_digest"] = publication(native)
                    run_request["session_native_history"] = native
                if self.data_source is not None:
                    run_request["session_data_binding"] = {
                        "namespace_id": self.namespace_id,
                        "dataset_id": self.data_source["dataset_id"],
                        "resource_id": self.key.resource_id,
                    }
                native_recall = (
                    getattr(self, "checkpoint_native_recall", None)
                    if self.binding_revision == 1
                    else None
                )
                if (
                    "session_tree_protocol" in self.binding["manifest"] or native_recall
                ) and run_request["definition"]["kind"] in {
                    "graph",
                    "team",
                    "dynamic",
                }:
                    from .temporal_session_tree import root_lineage

                    run_request["session_lineage"] = root_lineage(
                        run_request,
                        run_id,
                        self.namespace_id,
                        self.binding,
                        self.scope,
                        checkpoint_recall=getattr(self, "checkpoint_root_recall", None),
                        member_recall=getattr(self, "checkpoint_member_recall", None)
                        if self.binding_revision == 1
                        else None,
                        native_recall=native_recall,
                    )
                if deadline_turn:
                    run_request["deadline_at"] = request["deadline_at"]
                    if deployment_deadline:
                        run_request[PUBLIC_MARKER] = 1
                    validate_deadline_run(
                        run_request,
                        self.binding["manifest"],
                        session_turn=True,
                        composite_session=composite_deadline or deployment_deadline,
                    )
                turn = TurnAdmission(
                    turn_id,
                    seq,
                    self.ref,
                    RunRef(
                        locator(self.namespace_id),
                        self.key.workspace,
                        self.key.principal,
                        run_id,
                        request_release_digest(run_request, self.binding["manifest"]),
                    ),
                    turn_input_digest(input_fields),
                    command,
                )
                candidate = {
                    "turn": turn.to_dict(),
                    "run_id": run_id,
                    "command_id": run_command,
                    "request": run_request,
                    **{
                        k: detached(self.binding[k])
                        for k in ("manifest", "task_queue", "activity_timeout")
                    },
                    "started": False,
                }
                if self.deployment_context is not None:
                    from .temporal_session_deployment_state import (
                        TemporalSessionDeploymentState,
                        build_intent,
                    )

                    deployment_id = self.binding["manifest"]["deployment_admission_protocol"][
                        "policy"
                    ]["deployment_id"]
                    original_intent = build_intent(
                        candidate,
                        self.binding,
                        deployment_id=deployment_id,
                        **self.deployment_context,
                    )
                    self.deployment_turns[command] = TemporalSessionDeploymentState(
                        original_intent, deployment_id=deployment_id
                    )
                self.active = candidate
                self.records.append(turn.to_dict())
                self.error = None
                outcome["turn"] = turn.to_dict()
        receipt_kind = "submit" if kind in {VISION_TURN_COMMAND, DEADLINE_TURN_COMMAND} else kind
        receipt = self._receipt(command, receipt_kind, outcome, rejected="error" in outcome)
        self.identities[command], self.receipts[command] = fingerprint, receipt
        self.command_refs[command] = detached(request.get("session_ref", self.ref.to_dict()))
        return detached(receipt)

    def start_intent(self):
        return detached(self.active)

    def mark_started(self):
        if self.deployment_context is not None:
            raise DefinitionMismatch(
                "Deployment Session start requires original Registry SDK evidence"
            )
        if self.active is not None:
            self.active["started"] = True
            self.started_runs.add(self.active["run_id"])

    def adopt_observation(self, proof):
        if self.deployment_context is not None:
            raise DefinitionMismatch(
                "Deployment Session publication requires positive retirement and observer ACK"
            )
        return self._adopt_observation(proof)

    def _adopt_observation(self, proof):
        if self.active is None:
            return False
        proof = detached(proof)
        turn = self.active
        if (
            proof["scope"] != self.scope
            or proof["snapshot"]["run_id"] != turn["run_id"]
            or proof["request"] != turn["request"]
            or proof["manifest"] != turn["manifest"]
            or proof["release_digest"] != turn["turn"]["run"]["release_digest"]
        ):
            raise DefinitionMismatch("Session observation differs from its original accepted Run")
        if not quiet(proof):
            return False
        from .temporal_bindings import request_release_digest

        descendants = proof.get("descendants", [])
        if type(descendants) is not list or len(descendants) > 4096:
            raise ValidationError("Invalid Session descendant evidence")
        by_id = {item["snapshot"]["run_id"]: item for item in descendants}
        if len(by_id) != len(descendants):
            raise ValidationError("Repeated Session descendant evidence")
        pending, seen = [proof], {turn["run_id"]}
        while pending:
            parent = pending.pop()
            children = parent["workflow"].get("children", [])
            if type(children) is not list:
                raise ValidationError("Invalid original Session child records")
            for child in children:
                if not child.get("dispatch_started"):
                    continue
                run_id = child["run_id"]
                if run_id in seen or len(seen) >= 4096 or run_id not in by_id:
                    raise DefinitionMismatch("Session child evidence is missing or cyclic")
                seen.add(run_id)
                actual = by_id[run_id]
                if (
                    actual["scope"] != self.scope
                    or actual["request"] != child["request"]
                    or actual["manifest"] != turn["manifest"]
                    or actual["release_digest"]
                    != request_release_digest(child["request"], turn["manifest"])
                ):
                    raise DefinitionMismatch("Session child differs from original ownership")
                if not quiet(actual):
                    return False
                pending.append(actual)
        if len(seen) != len(descendants) + 1:
            raise DefinitionMismatch("Session contains unrelated descendant evidence")
        snapshot = proof["snapshot"]
        native_mode = turn["manifest"].get("model_history_protocol") == 2
        native_candidate = None
        if snapshot["state"] == "succeeded" and native_mode:
            from .temporal_session_model_history import publish

            native_candidate = publish(self, [proof, *descendants])
        if snapshot["state"] == "succeeded" and (
            not native_mode or legacy_history_selected(turn["request"], turn["manifest"])
        ):

            def text(value):
                return value if isinstance(value, str) else canonical(value)

            pair = [
                {"role": "user", "content": text(turn["request"]["input"])},
                {"role": "assistant", "content": text(snapshot["result"])},
            ]
            if len(canonical(pair)) > HISTORY_CHARS:
                self.error = {"code": "session_history_capacity"}
                if self.deployment_context is None:
                    self.history_skip_turn_id = turn["turn"]["turn_id"]
                return False
            history = [*self.history, *pair]
            while len(history) > 128 or len(canonical(history)) > HISTORY_CHARS:
                history = history[2:]
            self.history = history
        if native_candidate is not None:
            self.native_history = native_candidate
        self.active, self.error = None, None
        self.history_skip_turn_id = None
        return True

    def deployment_turn(self, request=None):
        if self.deployment_context is None:
            raise DefinitionMismatch("Session deployment lifecycle is unavailable")
        command = (
            self.active["turn"]["command_id"]
            if request is None and self.active is not None
            else request.get("session_command_id")
            if type(request) is dict
            else None
        )
        entry = self.deployment_turns.get(command)
        if entry is None:
            raise DefinitionMismatch("Original Session deployment intent is unavailable")
        if request is not None:
            entry.check_selector(request)
        return entry

    def deployment_view(self, request):
        return self.deployment_turn(request).view()

    def deployment_command(self, request):
        entry = self.deployment_turn(request)
        intent = entry.intent
        return {
            "receipt": detached(self.receipts[intent["session_command_id"]]),
            "session_ref": intent["session_ref"],
        }

    def deployment_binding(self, request):
        from .temporal_deployment_admission import _exact

        _exact(request, {"scope", "namespace", "coordinator_execution_epoch", "session_ref"})
        if (
            self.deployment_context is None
            or request["scope"] != self.scope
            or any(
                request[name] != self.deployment_context[name]
                for name in ("namespace", "coordinator_execution_epoch")
            )
        ):
            raise DefinitionMismatch("Session binding belongs to another original coordinator")
        self._check_ref(request["session_ref"])
        ref = SessionRef.from_dict(request["session_ref"])
        binding = self.binding_history.get(ref.binding_revision)
        if binding is None or digest(binding) != ref.definition_digest:
            raise DefinitionMismatch("Session binding is not an original accepted revision")
        return detached(binding)

    def observe_command_receipt(self, command, fingerprint):
        if (
            type(command) is not str
            or not 1 <= len(command) <= 1024
            or type(fingerprint) is not str
            or len(fingerprint) != 64
            or any(ch not in "0123456789abcdef" for ch in fingerprint)
        ):
            raise ValidationError("Session receipt lookup requires exact original command identity")
        if command not in self.identities:
            return None
        if self.identities[command] != fingerprint:
            raise IdempotencyConflict("Session command ID identifies different content")
        return detached(self.receipts[command])

    def deployment_receipt(self, request):
        from .temporal_deployment_admission import _exact

        _exact(request, {"scope", "namespace", "coordinator_execution_epoch", "command_id"})
        if (
            self.deployment_context is None
            or request["scope"] != self.scope
            or any(
                request[name] != self.deployment_context[name]
                for name in ("namespace", "coordinator_execution_epoch")
            )
        ):
            raise DefinitionMismatch("Session receipt belongs to another original coordinator")
        receipt = self.receipts.get(request["command_id"])
        if receipt is None:
            return None
        outcome = receipt["outcome"]
        ref = outcome.get("session_ref") or outcome.get("turn", {}).get("session")
        if ref is None:
            # Rejected commands never grant a new binding; retain the original addressed ref.
            ref = self.command_refs[request["command_id"]]
        return {"receipt": detached(receipt), "session_ref": detached(ref)}

    def deployment_retry(self, request):
        entry = self.deployment_turn(request)
        return {"intent_digest": entry.intent["intent_digest"], "wake_recorded": entry.retry()}

    def deployment_hint(self, request):
        from .temporal_deployment_admission import _exact, _sha, _text
        from .temporal_session_deployment_state import START_SELECTOR_FIELDS

        _exact(request, START_SELECTOR_FIELDS | {"run_id", "execution_epoch", "change_token"})
        entry = self.deployment_turn({name: request[name] for name in START_SELECTOR_FIELDS})
        _sha(request["change_token"])
        _text(request["execution_epoch"])
        if request["run_id"] != entry.intent["run_id"] or (
            entry.view()["execution_epoch"] is not None
            and request["execution_epoch"] != entry.view()["execution_epoch"]
        ):
            raise DefinitionMismatch("Session hint changed original business Run identity")
        return (
            self.active is not None
            and self.active["turn"]["command_id"] == entry.intent["session_command_id"]
        )

    def adopt_deployment_registration(self, body, ack):
        entry = self.deployment_turn()
        entry.call_ended(ack, {"ok": True, "result": body})
        if ack["identity"]["mode"] != "register":
            raise DefinitionMismatch("Session registration requires its original mechanical call")
        entry.adopt_registration(body)
        entry.consume_result({"ok": True, "result": body})
        if entry.view()["phase"] == "started":
            self.active["started"] = True
            self.started_runs.add(self.active["run_id"])
        elif entry.view()["phase"] == "start-refused":
            self.active, self.error = None, None
        return entry.view()

    def adopt_deployment_observation(self, body, ack):
        entry = self.deployment_turn()
        proof = entry.validate_observation(body, ack)
        if proof is None:
            return False
        advanced = self._adopt_observation(proof)
        if advanced:
            entry.published = True
            entry.consume_result(body)
        return advanced

    def recover_deployment_result(self):
        if self.active is None:
            return False
        entry = self.deployment_turn()
        result = entry.recovered_result()
        if result is None:
            return False
        body, ack = result["body"], result["ack"]
        if ack["identity"]["mode"] == "register":
            self.adopt_deployment_registration(body["result"], ack)
        else:
            self.adopt_deployment_observation(body, ack)
        return True

    def snapshot(self):
        result = {
            "ref": self.ref.to_dict(),
            "binding_revision": self.binding_revision,
            "last_turn_seq": len(self.records),
            "active_run": None if self.active is None else self.active["turn"]["run"],
            "busy": self.active is not None,
            "error": detached(self.error),
        }
        if self.deployment_context is not None:
            result["deployment_close"] = {
                "pending_calls": sum(
                    call["end"] is None
                    for entry in self.deployment_turns.values()
                    for call in entry.calls.values()
                ),
                "unpublished_turns": sum(
                    entry.view()["phase"] != "start-refused" and not entry.published
                    for entry in self.deployment_turns.values()
                ),
            }
        return result

    def profile_binding(self):
        return {
            "schema_version": 1,
            "session_ref": self.ref.to_dict(),
            "profile_identity": detached(self.binding["manifest"].get("runtime_profile")),
            "task_queue": self.binding["task_queue"],
            "manifest_digest": digest(self.binding["manifest"]),
        }

    def turns(self, *, after=0, limit=100):
        if type(after) is not int or after < 0 or type(limit) is not int or not 1 <= limit <= 100:
            raise ValidationError("Turns require a nonnegative cursor and limit1..100")
        return copy.deepcopy([turn for turn in self.records if turn["turn_seq"] > after][:limit])
