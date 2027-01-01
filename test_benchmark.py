"""Tests for the fault benchmark, on the small state of the conformance cases."""

import json
from pathlib import Path

import pytest

import benchmark

RECORDED = json.loads((Path(__file__).resolve().parent / "conformance/cases.json").read_text(encoding="utf-8"))["recorded"]


@pytest.fixture
def state(tmp_path):
    path = tmp_path / "state.json"
    path.write_text(json.dumps(RECORDED), encoding="utf-8")
    return str(path)


def test_the_audit_finds_every_visible_fault_and_raises_no_false_alarm(state, capsys):
    assert benchmark.main(["--json", state]) == 0
    scores = json.loads(capsys.readouterr().out)
    assert set(scores) == {"none"} | set(benchmark.FAULTS)
    assert all(row["false_alarms"] == 0 for row in scores.values())
    for name, row in scores.items():
        assert name == "none" or row["injected"] == 1, name
        assert name.startswith("MAYBE") or row["found"] == (0 if name == "none" or name.startswith("BLIND") else 1), name


def test_a_verifier_that_misses_faults_fails_the_benchmark(state, capsys, monkeypatch):
    monkeypatch.setattr(benchmark, "findings", lambda case: [])
    assert benchmark.main([state]) == 1
    monkeypatch.setattr(benchmark, "findings", lambda case: [("1", problem) for problem in ("user", "gpus")])
    assert benchmark.main([state]) == 1 and "record missing" in capsys.readouterr().out
