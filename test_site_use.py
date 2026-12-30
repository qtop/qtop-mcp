"""Tests for serving agents at a site: from saved states only, and for one user only."""

import gzip
import json
import os

import pytest

import qtop_mcp
from test_benchmark import RECORDED

STATE = RECORDED["state"]


def run(capsys, *argv):
    code = qtop_mcp.main(list(argv))
    return code, json.loads(capsys.readouterr().out)


def record(folder, name, modified, **changes):
    path = folder / ("qtop_state_%s.json.gz" % name)
    path.write_bytes(gzip.compress(json.dumps(dict(RECORDED, **changes)).encode()))
    os.utime(str(path), (modified, modified))


@pytest.fixture
def folder(tmp_path, monkeypatch):
    """A directory with two states; running any command fails the test."""
    monkeypatch.setattr(qtop_mcp.mcp.subprocess, "run", lambda *args, **kwargs: pytest.fail("a command ran"))
    record(tmp_path, "b_older", 1000, observed_utc=["2026-12-22T11:00:00Z", "2026-12-22T11:00:02Z"])
    record(tmp_path, "a_newer", 2000)
    (tmp_path / ".qtop_state_c.json.gz").write_bytes(b"half written")
    return tmp_path


def test_a_directory_answers_from_the_state_recorded_last(capsys, folder):
    code, answer = run(capsys, "call", "cluster_summary", "--input", str(folder))
    result = answer["structuredContent"]
    assert code == 0 and result["collected_at"] == "2026-12-22T12:00:00Z" and result["staleness_seconds"] > 86400
    assert result["source"]["backend"] == "slurm"


def test_a_running_server_picks_up_the_next_state(folder):
    source = qtop_mcp.mcp.StateSource((), str(folder), max_age=0)
    assert source.get()[0]["collected_at"] == "2026-12-22T12:00:00Z"
    record(folder, "0_next", 3000, observed_utc=["2026-12-22T13:00:00Z"] * 2, scheduler="pbs")
    when, state = source.get()
    assert when["collected_at"] == "2026-12-22T13:00:00Z" and source.scheduler(state) == "pbs"


def test_an_empty_directory_is_an_error_and_never_an_empty_cluster(capsys, tmp_path):
    code, answer = run(capsys, "call", "cluster_summary", "--input", str(tmp_path))
    assert code == 6 and "no recorded state" in answer["content"][0]["text"]


def test_saved_states_can_be_masked(capsys, folder):
    _, answer = run(capsys, "call", "list_jobs", "--input", str(folder), "--", "-A")
    assert len(answer["structuredContent"]["jobs"]) == 3 and not any(name in json.dumps(answer) for name in ("alice", "bob", "n1"))
