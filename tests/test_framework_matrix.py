import json
import sys
from copy import deepcopy

import pytest

from evals.framework_matrix import SUITES, validate_report


def test_report_rejects_old_sdk_failed_rows_and_duplicate_case_identities():
    suite = next(suite for suite in SUITES if suite.name == "langgraph-recovery")
    report = {
        "versions": {"relf-agent": "0.1.0a8+candidate", "langgraph": "1.2.24"},
        "passed": 27,
        "total": 27,
        "results": [
            {"adapter": "relf", "case": f"case-{index}", "repeat": 1, "passed": True}
            for index in range(27)
        ],
    }
    assert validate_report(suite, report, "0.1.0a8+candidate") == (27, 0)
    with pytest.raises(ValueError, match="SDK version"):
        validate_report(suite, report, "0.1.0a8+other")

    invalid = deepcopy(report)
    invalid["results"][-1]["passed"] = False
    with pytest.raises(ValueError, match="failed row"):
        validate_report(suite, invalid, "0.1.0a8+candidate")

    invalid = deepcopy(report)
    invalid["results"][-1] = invalid["results"][0]
    with pytest.raises(ValueError, match="duplicate"):
        validate_report(suite, invalid, "0.1.0a8+candidate")


def test_structure_matrix_requires_settled_outputs():
    suite = next(suite for suite in SUITES if suite.name == "structured-output")
    for scope in (
        {"relf_rejection": "legacy-unknown", "known_gap_observations": 0},
        {"relf_rejection": "settled", "known_gap_observations": 1},
    ):
        report = {"versions": {"relf-agent": "0.1.0a8+candidate"}, **scope}
        with pytest.raises(ValueError, match="settled"):
            validate_report(suite, report, "0.1.0a8+candidate")


def test_specialist_report_counts_independent_dispatch_checks():
    suite = next(suite for suite in SUITES if suite.name == "openai-agent-tools")
    report = {
        "versions": {"relf-agent": "0.1.0a8+candidate"},
        "paired": {
            "passed": 24,
            "total": 24,
            "rows": [{"id": f"paired-{i}", "passed": True} for i in range(24)],
        },
        "openai_delegation_gate": {
            "passed": 3,
            "total": 3,
            "rows": [{"id": f"independent-{i}", "passed": True} for i in range(3)],
        },
    }
    assert validate_report(suite, report, "0.1.0a8+candidate") == (24, 3)
    report["openai_delegation_gate"]["rows"][0]["passed"] = False
    with pytest.raises(ValueError, match="failed row"):
        validate_report(suite, report, "0.1.0a8+candidate")


def test_specialist_approval_stops_before_running_cases_if_fixture_drifted(
    tmp_path, monkeypatch, capsys
):
    from evals.specialist_approval_comparison import __main__ as specialist

    fixture = tmp_path / "evals/agent_tool_comparison/fixture.py"
    fixture.parent.mkdir(parents=True)
    fixture.write_text("# fixture drifted\n")
    manifest = tmp_path / "evals/specialist_approval_comparison/inputs.json"
    manifest.parent.mkdir()
    manifest.write_text(json.dumps({"evals/agent_tool_comparison/fixture.py": "0" * 64}))
    output = tmp_path / "results"

    def fail_if_called(*args, **kwargs):
        pytest.fail("Drifted comparison must fail before running a case")

    monkeypatch.setattr(specialist, "ROOT", tmp_path, raising=False)
    monkeypatch.setattr(specialist, "evaluate", fail_if_called)
    monkeypatch.setattr(sys, "argv", ["specialist_approval_comparison", "--output", str(output)])
    with pytest.raises(SystemExit) as error:
        specialist.main()
    assert error.value.code == 2
    assert "evals/agent_tool_comparison/fixture.py" in capsys.readouterr().err
    assert not output.exists()
