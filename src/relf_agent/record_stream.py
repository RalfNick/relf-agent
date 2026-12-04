"""Bounded paginated record pipelines over the existing Dynamic DAG authority."""

import json

from .capacity_rules import MAX_RUN_TREE
from .dag_planning import DAGNode, DAGProposal
from .errors import ValidationError
from .orchestration_types import DynamicWorkflowSpec, _integer, _JsonValue
from .planning import PlanningRequest, Verification
from .types import _require_text, canonical, digest
from .workflow import GraphNode, GraphWorkflowSpec, InputMap, Literal, ValueRef, decode_binding

POLICY_KIND = "record-stream-policy"
PARTITIONED_KIND = "partitioned-record-stream-policy"
RECORD_STREAM_KINDS = (POLICY_KIND, PARTITIONED_KIND)
POLICY_NAME = "record-stream"
MAX_PAGE_BYTES = 32 * 1024
MEMBERS = ("source", "operator", "sink")
WINDOW = "window"
EVIDENCE = "window_evidence"


def _token(value, label, limit):
    _require_text(value, label)
    try:
        size = len(value.encode("utf-8"))
    except UnicodeError as exc:
        raise ValidationError(f"{label} requires UTF-8") from exc
    if size > limit:
        raise ValidationError(f"{label} exceeds its byte limit")
    return value


def _cursor(value):
    return None if value is None else _token(value, "Stream cursor", 1024)


def _stream_input(task, *, window=False):
    fields = {"cursor", "parameters"}
    if window:
        fields.add(EVIDENCE)
    if (
        not isinstance(task, dict)
        or set(task) - fields
        or not isinstance(task.get("parameters", {}), dict)
    ):
        raise ValidationError("Stream input accepts a cursor and object parameters")
    return _cursor(task.get("cursor")), task.get("parameters", {})


def _evidence(value):
    if not isinstance(value, dict) or set(value) != {"cursors", "records"}:
        raise ValidationError("Record stream requires original cursor and record digests")
    for items in value.values():
        if (
            not isinstance(items, list)
            or len(items) >= MAX_RUN_TREE
            or any(
                not isinstance(item, str)
                or len(item) != 64
                or any(char not in "0123456789abcdef" for char in item)
                for item in items
            )
            or len(set(items)) != len(items)
        ):
            raise ValidationError("Record stream window evidence is malformed or repeated")
    return set(value["cursors"]), set(value["records"])


class StreamRecord(_JsonValue):
    def __init__(self, id, value):
        self._data_json = canonical({"id": _token(id, "Stream record ID", 256), "value": value})


class RecordPage(_JsonValue):
    def __init__(self, records, next_cursor=None):
        if (
            not isinstance(records, (list, tuple))
            or len(records) > 32
            or any(type(record) is not StreamRecord for record in records)
            or len({record.id for record in records}) != len(records)
        ):
            raise ValidationError("Stream page requires up to 32 distinct StreamRecord values")
        cursor = _cursor(next_cursor)
        if not records and cursor is not None:
            raise ValidationError("An empty stream page must close the source")
        encoded = canonical(
            {"records": [record.to_dict() for record in records], "next_cursor": cursor}
        )
        if len(encoded.encode("utf-8")) > MAX_PAGE_BYTES:
            raise ValidationError("Stream page exceeds the encoded byte limit")
        self._data_json = encoded

    @classmethod
    def from_dict(cls, value):
        if (
            not isinstance(value, dict)
            or set(value) != {"records", "next_cursor"}
            or not isinstance(value["records"], list)
            or len(value["records"]) > 32
            or any(
                not isinstance(row, dict) or set(row) != {"id", "value"} for row in value["records"]
            )
        ):
            raise ValidationError("Source must return a RecordPage")
        return cls([StreamRecord(**record) for record in value["records"]], value["next_cursor"])


class SequenceRecordSource:
    """Default read-only executor over an immutable ordered sequence."""

    def __init__(self, records):
        if not isinstance(records, (list, tuple)) or any(
            type(row) is not StreamRecord for row in records
        ):
            raise ValidationError("Sequence source requires StreamRecord values")
        if len({record.id for record in records}) != len(records):
            raise ValidationError("Sequence source record IDs must be unique")
        self._records_json = canonical([record.to_dict() for record in records])

    @property
    def identity(self):
        return {
            "kind": "sequence-record-source",
            "version": "1",
            "records_digest": digest(self._records_json),
        }

    async def execute(self, input, config, context):
        cursor = _cursor(input["cursor"])
        if cursor is not None and (
            len(cursor) > 10
            or not cursor.isascii()
            or not cursor.isdecimal()
            or str(int(cursor)) != cursor
        ):
            raise ValidationError("Sequence source cursor is invalid")
        offset = 0 if cursor is None else int(cursor)
        limit = input["limit"]
        _integer(limit, "Stream page size", 1, 32)
        records = json.loads(self._records_json)
        if offset > len(records):
            raise ValidationError("Sequence source cursor exceeds the source length")
        end = offset + limit
        return RecordPage(
            [StreamRecord(**record) for record in records[offset:end]],
            str(end) if end < len(records) else None,
        ).to_dict()


class RecordValueOperator:
    """Default read-only operator that forwards the record value unchanged."""

    identity = {"kind": "record-value-operator", "version": "1"}

    async def execute(self, input, config, context):
        return input["value"]


def _operator_executors(graph):
    nodes, output = graph.get("nodes", []), graph.get("output")
    if graph.get("kind") != "graph" or not nodes or any(not n.get("executor") for n in nodes):
        raise ValidationError("Record operator graph requires managed executor nodes")
    fields = (
        output.get("fields")
        if isinstance(output, dict) and output.get("kind") == "object"
        else None
    )
    if not (
        isinstance(fields, dict)
        and set(fields) == {"id", "value"}
        and decode_binding(fields["id"]) == ValueRef(path=("id",))
    ):
        raise ValidationError("Record operator graph must bind the original record ID and a value")
    return [node["executor"] for node in nodes]


def _operator_tree_limit(*, page_size, max_pages, windows, stages):
    _integer(page_size, "Stream page size", 1, 32)
    _integer(max_pages, "Stream page limit", 1, 16)
    # Each Temporal member has its own parent and executor children. A page
    # has one source, then an operator graph and a sink for each record.
    per_window = 1 + max_pages * (2 + page_size * (stages + 3))
    total = per_window if windows is None else 1 + windows * per_window
    if total > MAX_RUN_TREE:
        raise ValidationError("Record operator graph exceeds the finite Run tree allowance")


def validate_policy_pair(planner, verifier, definition, tools, *, partition_stream=False):
    """A cursor advances only through its matched pure verifier and declared DAG."""
    if (
        planner.get("kind") not in RECORD_STREAM_KINDS
        and verifier.get("kind") not in RECORD_STREAM_KINDS
    ):
        return
    if planner != verifier or definition.get("plan_mode") != "dag":
        raise ValidationError("Record stream requires the same planner and verifier in DAG mode")
    if planner.get("kind") == PARTITIONED_KIND:
        from .partitioned_record_stream import validate_partition_definition

        if not partition_stream:
            raise ValidationError("Partitioned stream requires its registered RecordStreamPolicy")
        validate_partition_definition(planner, definition)
        return
    windows = None
    if set(definition["members"]) == {WINDOW}:
        windows = planner.get("max_windows")
        _integer(windows, "Record stream window limit", 1, 32)
        window = definition["members"][WINDOW]
        page_size, pages = planner.get("page_size"), planner.get("max_pages")
        _integer(page_size, "Stream page size", 1, 32)
        _integer(pages, "Stream page limit", 1, 16)
        steps = pages * (1 + 2 * page_size)
        if (
            definition["max_steps"] != windows
            or definition["max_revisions"] != windows
            or definition["max_concurrency"] != 1
            or window.get("kind") != "dynamic"
            or window.get("plan_mode") != "dag"
            or window["planner"] != definition["planner"]
            or window["verifier"] != definition["verifier"]
            or window["max_steps"] != steps
            or window["max_revisions"] != 2 * pages
            or definition["child_budget"] != steps * window["child_budget"]
        ):
            raise ValidationError("Record stream requires its fixed sequential window definition")
        definition = window
    if set(definition["members"]) != set(MEMBERS):
        raise ValidationError("Record stream requires source, operator and sink members")
    for role, member in definition["members"].items():
        nodes = member.get("nodes", [])
        if role == "operator" and (len(nodes) > 1 or planner.get("operator_graphs") is True):
            if planner.get("operator_graphs") is not True:
                raise ValidationError(
                    "Record operator graph requires operator_graphs to be enabled"
                )
            names = _operator_executors(member)
            specs = [tools.get("__relf_node__:" + name, {}) for name in names]
            if any(spec.get("effect") != "read_only" for spec in specs):
                raise ValidationError("Record operator graph requires read-only executors")
            if definition["child_budget"] < sum(spec["cost"] for spec in specs):
                raise ValidationError("Record operator graph exceeds the child credit allowance")
            _operator_tree_limit(
                page_size=planner.get("page_size"),
                max_pages=planner.get("max_pages"),
                windows=windows,
                stages=len(names),
            )
            continue
        if member.get("kind") != "graph" or len(nodes) != 1 or not nodes[0].get("executor"):
            raise ValidationError("Each record stream member must have one managed executor")
        if (
            role != "sink"
            and tools.get("__relf_node__:" + nodes[0]["executor"], {}).get("effect") != "read_only"
        ):
            raise ValidationError("Record stream source and operator require read-only executors")


class RecordStreamPolicy(_JsonValue):
    def __init__(
        self, *, page_size=1, max_pages=4, max_windows=None, version="1", operator_graphs=False
    ):
        _integer(page_size, "Stream page size", 1, 32)
        _integer(max_pages, "Stream page limit", 1, 16)
        _require_text(version, "Record stream policy version")
        if type(operator_graphs) is not bool:
            raise ValidationError("Record stream operator_graphs requires a boolean")
        steps = max_pages * (1 + 2 * page_size)
        if steps > 256:
            raise ValidationError("Stream page limits exceed the finite child allowance")
        if max_windows is not None:
            _integer(max_windows, "Record stream window limit", 1, 32)
            if 1 + max_windows * (steps + 1) > MAX_RUN_TREE:
                raise ValidationError("Record stream windows exceed the finite Run tree allowance")
        self._data_json = canonical(
            {
                "kind": POLICY_KIND,
                "version": version,
                "page_size": page_size,
                "max_pages": max_pages,
                **({"max_windows": max_windows} if max_windows is not None else {}),
                **({"operator_graphs": True} if operator_graphs else {}),
            }
        )

    @property
    def identity(self):
        return self.to_dict()

    def workflow(
        self,
        name,
        registry,
        *,
        source,
        operator,
        sink,
        max_concurrency=1,
        source_config=None,
        operator_config=None,
        sink_config=None,
    ):
        """Assemble existing managed nodes with fixed source/operator/sink roles."""
        members, costs = {}, []
        max_windows = self.to_dict().get("max_windows")
        for role, executor, config in zip(
            MEMBERS,
            (source, operator, sink),
            (source_config, operator_config, sink_config),
            strict=True,
        ):
            if role == "operator" and isinstance(executor, GraphWorkflowSpec):
                if self.to_dict().get("operator_graphs") is not True:
                    raise ValidationError(
                        "Record operator graph requires operator_graphs to be enabled"
                    )
                if config is not None:
                    raise ValidationError("Set operator graph configuration on its nodes")
                names = _operator_executors(executor.to_dict())
                specs = [registry.get(name).spec for name in names]
                if any(spec.effect != "read_only" for spec in specs):
                    raise ValidationError("Record operator graph requires read-only executors")
                _operator_tree_limit(
                    page_size=self.page_size,
                    max_pages=self.max_pages,
                    windows=max_windows,
                    stages=len(names),
                )
                members[role] = executor
                costs.append(sum(spec.cost for spec in specs))
                continue
            spec = registry.get(executor).spec
            if role != "sink" and spec.effect != "read_only":
                raise ValidationError(
                    "Record stream source and operator require read-only executors"
                )
            costs.append(spec.cost)
            output = ValueRef("execute")
            if role != "source":
                output = InputMap({"id": ValueRef(path=("id",)), "value": output})
            members[role] = GraphWorkflowSpec(
                role,
                [GraphNode("execute", executor=executor, config={} if config is None else config)],
                output=output,
            )
        window = DynamicWorkflowSpec(
            name if max_windows is None else f"{name}-window",
            members,
            planner=POLICY_NAME,
            verifier=POLICY_NAME,
            plan_mode="dag",
            child_budget=max(costs),
            max_concurrency=max_concurrency,
            max_revisions=2 * self.max_pages,
            max_steps=self.max_pages * (1 + 2 * self.page_size),
        )
        if max_windows is None:
            return window
        return DynamicWorkflowSpec(
            name,
            {WINDOW: window},
            planner=POLICY_NAME,
            verifier=POLICY_NAME,
            plan_mode="dag",
            child_budget=window.max_steps * window.child_budget,
            max_concurrency=1,
            max_revisions=max_windows,
            max_steps=max_windows,
        )

    def _window_progress(self, request, *, verifying):
        limit = self.to_dict().get("max_windows")
        if limit is None:
            raise ValidationError("Record stream window continuation requires max_windows")
        _integer(request.revision, "Record stream window revision", 0, limit - 1)
        cursor, parameters = _stream_input(request.task)
        results = request.results
        if len(results) != request.revision + int(verifying):
            raise ValidationError("Record stream window history differs from its original revision")
        seen_cursors = set() if cursor is None else {digest(cursor)}
        seen_records, seen_calls = set(), set()
        pages = 0
        closed = False
        for event in results:
            if (
                closed
                or not isinstance(event, dict)
                or set(event) != {"id", "member", "result"}
                or event["member"] != WINDOW
            ):
                raise ValidationError("Record stream requires original settled window results")
            call_id = _token(event["id"], "Window call ID", 1024)
            value = event["result"]
            if (
                call_id in seen_calls
                or not isinstance(value, dict)
                or set(value) != {"pages", "records", "closed", "next_cursor", EVIDENCE}
            ):
                raise ValidationError("Record stream window result is malformed or repeated")
            seen_calls.add(call_id)
            cursor = _cursor(value["next_cursor"])
            closed = value["closed"]
            if type(closed) is not bool or closed != (cursor is None):
                raise ValidationError("Record stream window closure differs from its cursor")
            count = value["pages"]
            _integer(count, "Record stream window page count", 1, self.max_pages)
            _integer(
                value["records"],
                "Record stream window record count",
                count - int(closed),
                count * self.page_size,
            )
            cursors, records = _evidence(value[EVIDENCE])
            if (
                len(cursors) != count - int(closed)
                or len(records) != value["records"]
                or cursors & seen_cursors
                or records & seen_records
                or not closed
                and (count != self.max_pages or value[EVIDENCE]["cursors"][-1] != digest(cursor))
            ):
                raise ValidationError("Record stream window evidence differs from its checkpoint")
            seen_cursors.update(cursors)
            seen_records.update(records)
            pages += count
        progress = {
            "windows": len(results),
            "pages": pages,
            "records": len(seen_records),
            "closed": closed,
            "next_cursor": cursor,
        }
        evidence = {"cursors": sorted(seen_cursors), "records": sorted(seen_records)}
        return progress, evidence, parameters

    def _progress(self, request, *, verifying):
        if not isinstance(request, PlanningRequest) or set(request.members) != set(MEMBERS):
            raise ValidationError("Record stream requires its original three members")
        task, revision = request.task, request.revision
        _integer(revision, "Record stream revision", 0, 2 * self.max_pages - 1)
        window = "max_windows" in self.identity
        cursor, _ = _stream_input(task, window=window)
        prior_cursors, prior_records = _evidence(task.get(EVIDENCE)) if window else (set(), set())
        pages, completions, seen_records, seen_calls = [], [], set(), set()
        seen_cursors = {cursor}
        for event in request.results:
            if not isinstance(event, dict) or set(event) != {"id", "member", "result"}:
                raise ValidationError("Record stream requires exact adopted child results")
            call_id = _token(event["id"], "Stream call ID", 1024)
            if call_id in seen_calls:
                raise ValidationError("Record stream received a duplicate result identity")
            seen_calls.add(call_id)
            if event["member"] == "source":
                if pages and cursor is None:
                    raise ValidationError("Record stream read after the source closed")
                page = RecordPage.from_dict(event["result"])
                ids = {record["id"] for record in page.records}
                if (
                    len(ids) > self.page_size
                    or ids & seen_records
                    or prior_records
                    and any(digest(ident) in prior_records for ident in ids)
                ):
                    raise ValidationError("Source returned excess or duplicate stream records")
                cursor = page.next_cursor
                if cursor is not None:
                    if cursor in seen_cursors or prior_cursors and digest(cursor) in prior_cursors:
                        raise ValidationError("Source repeated a stream cursor")
                    seen_cursors.add(cursor)
                pages.append((page, ids))
                completions.append({"operator": set(), "sink": set()})
                seen_records.update(ids)
                continue
            role, result = event["member"], event["result"]
            if (
                not completions
                or role not in {"operator", "sink"}
                or not isinstance(result, dict)
                or set(result) != {"id", "value"}
            ):
                raise ValidationError("Record stream received an unexpected child result")
            record_id = _token(result["id"], "Stream record ID", 256)
            completed = completions[-1]
            if (
                record_id not in pages[-1][1]
                or record_id in completed[role]
                or role == "sink"
                and record_id not in completed["operator"]
            ):
                raise ValidationError("Record stream result does not match its original record")
            completed[role].add(record_id)
        expected_pages = (revision + 1) // 2 + int(verifying and revision % 2 == 0)
        processed_pages = revision // 2 + int(verifying and revision % 2 == 1)
        if len(pages) != expected_pages:
            raise ValidationError("Record stream page history differs from its original revision")
        for index, ((_, ids), completed) in enumerate(zip(pages, completions, strict=True)):
            expected = ids if index < processed_pages else set()
            if completed["operator"] != expected or completed["sink"] != expected:
                raise ValidationError("Record stream checkpoint requires all original sink results")
        return [page for page, _ in pages], cursor, len(seen_records)

    async def plan(self, request, caller):
        if isinstance(request, PlanningRequest) and request.members == [WINDOW]:
            progress, evidence, parameters = self._window_progress(request, verifying=False)
            if progress["closed"]:
                raise ValidationError("A closed record stream has no next window")
            return DAGProposal(
                [
                    DAGNode(
                        WINDOW,
                        WINDOW,
                        input=Literal(
                            {
                                "cursor": progress["next_cursor"],
                                "parameters": parameters,
                                EVIDENCE: evidence,
                            }
                        ),
                    )
                ]
            )
        pages, cursor, _ = self._progress(request, verifying=False)
        if request.revision % 2 == 0:
            if pages and cursor is None:
                raise ValidationError("A closed stream has no next page")
            nodes = [
                DAGNode(
                    "page",
                    "source",
                    input=Literal(
                        {
                            "cursor": cursor,
                            "limit": self.page_size,
                            "parameters": request.task.get("parameters", {}),
                        }
                    ),
                )
            ]
        else:
            nodes = []
            for index, record in enumerate(pages[-1].records):
                operator = f"operator-{index}"
                nodes.extend(
                    [
                        DAGNode(operator, "operator", input=Literal(record)),
                        DAGNode(
                            f"sink-{index}",
                            "sink",
                            depends_on=(operator,),
                            input=ValueRef(operator),
                        ),
                    ]
                )
        constraints = request.to_dict().get("constraints", {})
        for field in ("remaining_steps", "max_nodes"):
            if field in constraints and constraints[field] < len(nodes):
                raise ValidationError("Record stream exceeds the remaining child allowance")
        return DAGProposal(nodes)

    def verify(self, request):
        if isinstance(request, PlanningRequest) and request.members == [WINDOW]:
            progress, _, _ = self._window_progress(request, verifying=True)
            if progress["closed"] or progress["windows"] == self.max_windows:
                return Verification("succeeded", progress)
            return Verification("replan", progress)
        pages, cursor, count = self._progress(request, verifying=True)
        if request.revision % 2 == 0 and pages[-1].records:
            return Verification("replan")
        checkpoint = {
            "pages": len(pages),
            "records": count,
            "closed": cursor is None,
            "next_cursor": cursor,
        }
        if cursor is None or len(pages) == self.max_pages:
            if "max_windows" in self.identity:
                checkpoint[EVIDENCE] = {
                    "cursors": [
                        digest(page.next_cursor) for page in pages if page.next_cursor is not None
                    ],
                    "records": [digest(record["id"]) for page in pages for record in page.records],
                }
            return Verification("succeeded", checkpoint)
        return Verification("replan", checkpoint)
