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


def test_one_user_sees_own_jobs_in_full_and_the_totals_of_all(folder):
    server = qtop_mcp.mcp.Server(qtop_mcp.mcp.StateSource((), str(folder), max_age=0, user="bob"))

    def ask(name, **arguments):
        return server.call_tool({"name": name, "arguments": arguments})

    jobs = ask("list_jobs")["structuredContent"]["jobs"]
    assert [(job["id"], job["user"]) for job in jobs] == [("2", "bob"), ("3", "bob")] and jobs[0]["reason"] == "Priority"
    assert ask("cluster_summary")["structuredContent"]["jobs"]["total"] == 3
    others = ask("list_jobs", user="(other)")["structuredContent"]["jobs"]
    assert [(job["id"], job["nodes"]) for job in others] == [("other-1", ["n1"])]
    assert ask("list_nodes", tier="partial")["structuredContent"]["nodes"][0]["jobs"] == ["other-1"]
    assert ask("job_status", job_id="other-1")["structuredContent"]["placement"][0]["device_indices"] == [0]
    assert ask("job_status", job_id="1")["_meta"]["qtop/error"]["kind"] == "not_found"
    assert "for the user bob" in server.instructions()
    everything = [ask(name) for name in qtop_mcp.mcp.TOOLS if name != "job_status" and name not in qtop_mcp.mcp.OPTIONS]
    assert "alice" not in json.dumps(everything)


def test_a_hidden_job_keeps_its_number_when_others_come_and_go(folder):
    source = qtop_mcp.mcp.StateSource((), str(folder), max_age=0, user="bob")
    source.get()
    newcomer = {"id": "0", "user": "carol", "state": "PD", "queue": "gpu"}
    record(folder, "next", 3000, state=dict(STATE, jobs=[newcomer] + STATE["jobs"]))
    assert [job["id"] for job in source.get()[1]["jobs"]] == ["other-2", "other-1", "2", "3"]


def test_me_is_the_account_that_runs_the_server(capsys, folder, monkeypatch):
    monkeypatch.setattr(qtop_mcp.getpass, "getuser", lambda: "alice")
    code, answer = run(capsys, "call", "list_jobs", "--me", "--input", str(folder))
    assert code == 0 and [job["id"] for job in answer["structuredContent"]["jobs"]] == ["1"]
