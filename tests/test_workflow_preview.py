"""Declaration preview stays offline and preserves the declared dependency meanings."""

import json

import pytest

import relf_agent as r
from relf_agent.cli import main
from relf_agent.errors import ValidationError


def graph():
    return r.GraphWorkflowSpec(
        "Review",
        [
            r.GraphNode("lookup", executor="identity"),
            r.GraphNode(
                "review", agent=r.AgentSpec("judge", "private prompt"), depends_on=("lookup",)
            ),
            r.GraphNode(
                "publish",
                tool="save",
                depends_on=("review",),
                when=r.BranchCondition(r.ValueRef("review"), True),
            ),
        ],
        input_schema={"type": "object", "required": ["record"]},
    )


def declare(tmp_path, spec):
    path = tmp_path / "workflow.json"
    path.write_text(json.dumps(spec.to_dict()), encoding="utf-8")
    return path


def test_sdk_nested_preview_distinguishes_member_selection_from_static_edges():
    team = r.TeamSpec("team", {"review": graph(), "qa": r.AgentSpec("qa", "private prompt")})
    spec = r.DynamicWorkflowSpec("flow", {"team": team}, plan_mode="dag")
    report = r.preview_definition(spec)
    root = report["topology"]
    assert root["kind"] == "dynamic"
    assert root["routing"] == "runtime" and root["planner"] == "dag-rule"
    child = root["members"][0]["topology"]
    assert child["routing"] == "runtime" and "depends_on" not in root["members"][0]
    inner = child["members"][0]["topology"]
    assert [(n["id"], n["kind"], n["depends_on"]) for n in inner["nodes"]] == [
        ("lookup", "executor", []),
        ("review", "agent", ["lookup"]),
        ("publish", "tool", ["review"]),
    ]
    assert inner["nodes"][-1]["conditional"]
    assert "private prompt" not in json.dumps(report)
    assert report == r.preview_definition(spec)


def test_bound_definition_has_same_topology_and_distinct_digest():
    plain = graph()
    wrapped = r.BoundDefinition(
        plain,
        {
            "graph/nodes/review": r.AgentBindingDescriptor(
                knowledge=r.BindingSelection.ref(
                    "policies", "1", selector={"namespace": "private selector"}
                )
            )
        },
    )
    report = r.preview_definition(wrapped)
    other = r.preview_definition(plain)
    assert report["topology"] == other["topology"]
    assert report["definition_digest"] != other["definition_digest"]
    assert report["bindings"] == {
        "graph/nodes/review": {
            "knowledge": {"mode": "ref", "component_id": "policies", "version": "1"}
        }
    }


def test_sample_is_validated_without_including_its_values():
    task = {"record": "private user input"}
    report = r.preview_definition(graph(), task_input=task)
    assert report["sample_input_checked"] is True
    assert "private user input" not in json.dumps(report)
    with pytest.raises(ValidationError, match="Workflow input does not match"):
        r.preview_definition(graph(), task_input=None)


def test_profile_validation_never_instantiates_factories(tmp_path):
    def uncalled(*_):
        raise AssertionError("Must not instantiate a factory")

    registry = r.ComponentRegistry()
    registry.register("provider", "offline-validation", uncalled)
    profile = r.RuntimeProfile("test", "1", {"default": {"adapter": "offline-validation"}})
    builder = r.RuntimeBuilder(registry, base_dir=tmp_path, store_factory=uncalled)
    assert builder.validate_profile(profile) == profile.identity
    assert tuple(tmp_path.iterdir()) == ()


def test_cli_validates_and_previews_without_creating_runs(tmp_path, capsys):
    path = declare(tmp_path, graph())
    catalog = tmp_path / "runtime.toml"
    catalog.write_text(
        'schema_version = 1\n[default]\nname = "offline"\nversion = "1"\n'
        '[[profiles]]\nname = "offline"\nversion = "1"\n'
        '[profiles.providers.default]\nadapter = "offline-echo"\n',
        encoding="utf-8",
    )
    db = tmp_path / "runs.sqlite"
    options = ["--db", str(db), "--config", str(catalog), "preview", "--spec", str(path)]
    assert main([*options, "--input-json", '{"record":"42"}']) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["profile"]["name"] == "offline"
    assert report["sample_input_checked"]
    assert main([*options, "--input-json", "{}"]) == 2
    assert json.loads(capsys.readouterr().err)["code"] == "validation_error"
    assert not db.exists()


def test_cli_factory_option_cannot_execute_in_preview(tmp_path, capsys, monkeypatch):
    def uncalled(*_):
        raise AssertionError("Must not load a runtime")

    monkeypatch.setattr("relf_agent.cli.load_engine", uncalled)
    spec = declare(tmp_path, graph())
    assert main(["--factory", "invalid:factory", "preview", "--spec", str(spec)]) == 2
    assert "factory" in json.loads(capsys.readouterr().err)["message"]


def test_cli_mermaid_renders_dependency_and_escapes_labels(tmp_path, capsys):
    raw = graph().to_dict()
    raw["name"] = '"]\nclick n0 "https://example.invalid"'
    spec = declare(tmp_path, r.GraphWorkflowSpec.from_dict(raw))
    assert main(["preview", "--spec", str(spec), "--mermaid"]) == 0
    output = capsys.readouterr().out
    assert output.startswith("flowchart TD\n")
    assert " --> " in output and "lookup" in output and "publish" in output
    assert '\nclick n0 "' not in output and "https://example.invalid" not in output


def test_cli_refuses_invalid_workflow_types_before_loading_an_engine(tmp_path, capsys):
    spec = tmp_path / "workflow.json"
    spec.write_text('{"kind":[]}', encoding="utf-8")
    db = tmp_path / "runs.sqlite"
    args = ["--db", str(db)]
    assert main([*args, "preview", "--spec", str(spec)]) == 2
    assert json.loads(capsys.readouterr().err)["code"] == "validation_error"
    assert (
        main(
            [
                *args,
                "--factory",
                "not_imported:create_engine",
                "run",
                "--spec",
                str(spec),
                "--input",
                "hello",
                "--command-id",
                "test",
            ]
        )
        == 2
    )
    assert "Spec kind" in json.loads(capsys.readouterr().err)["message"]
    assert not db.exists()


def test_cli_invalid_catalog_rejects_before_profile_construction(tmp_path, capsys):
    path = declare(tmp_path, graph())
    catalog = tmp_path / "runtime.toml"
    catalog.write_text(
        'schema_version = 1\n[default]\nname = "offline"\nversion = "1"\n'
        '[[profiles]]\nname = "offline"\nversion = "1"\n'
        '[profiles.providers.default]\nadapter = "missing-adapter"\n',
        encoding="utf-8",
    )
    db = tmp_path / "runs.sqlite"
    assert main(["--db", str(db), "--config", str(catalog), "preview", "--spec", str(path)]) == 2
    assert json.loads(capsys.readouterr().err)["code"] == "validation_error"
    assert not db.exists()
