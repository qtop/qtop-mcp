"""Tests for finished_jobs, a prototype: no line of the accounting below came from a real cluster."""

import json
import os

import pytest

import qtop_mcp
import qtop_mcp_finished as finished
from test_benchmark import RECORDED

HEADER = "|".join(finished.FIELDS)
DAY = "2026-12-22T"
ROWS = """\
100|alice|gpu|COMPLETED|0:0|{d}08:00:00|{d}09:00:00|{d}10:00:00|3600|120|8|04:00:00|| billing=8,cpu=8,gres/gpu:a100=2,gres/gpu=2,mem=64G,node=1
100.batch|||COMPLETED|0:0|{d}09:00:00|{d}09:00:00|{d}10:00:00|3600||8|00:00:01|2048K|cpu=8,mem=64G,node=1
100.extern|||COMPLETED|0:0|{d}09:00:00|{d}09:00:00|{d}10:00:00|3600||8|00:00:00|0|cpu=8,mem=64G,node=1
100.0|||COMPLETED|0:0|{d}09:00:00|{d}09:00:00|{d}10:00:00|3600||8|03:59:59|1.5G|cpu=8,mem=64G,node=1
101|bob|gpu|TIMEOUT|0:0|{d}08:00:00|{d}09:00:00|{d}11:00:00|7200|120|4|1-02:00:00.500||cpu=4,mem=8192M
101.batch|||CANCELLED|0:15|{d}09:00:00|{d}09:00:00|{d}11:00:01|7201||4|1-02:00:00.500|8192|cpu=4,mem=8192M
102|bob|gpu|CANCELLED by 1001|0:0|{d}08:00:00|None|{d}08:30:00|0|UNLIMITED|0|00:00:00||
103_1|carol|cpu|FAILED|3:0|{d}08:00:00|{d}09:00:00|{d}09:01:00|60|10|1|01:02.500||cpu=1
103_2|carol|cpu|OUT_OF_MEMORY|0:125|{d}08:00:00|{d}09:00:00|{d}09:02:00|120|10|1|00:30||cpu=1,mem=1G
104|carol|cpu|NODE_FAIL|1:0|{d}08:00:00|{d}09:00:00|{d}09:03:00|180|10|1|00:30||cpu=1,mem=1G
104|carol|cpu|COMPLETED|0:0|{d}09:03:10|{d}09:04:00|{d}12:00:00|10560|999|1|02:00:00||cpu=1,mem=1G
105+0|carol|cpu|RUNNING|0:0|{d}08:00:00|{d}09:00:00|Unknown|60|10|1|00:00||cpu=1
105+0.batch|||RUNNING|0:0|{d}08:00:00|{d}09:00:00|Unknown|60||1|00:00||cpu=1
106|dave|cpu|a new state|0:0|{d}08:00:00|{d}09:00:00|{d}09:03:00|180|10|1|00:30||cpu=1
""".replace("{d}", DAY).replace("| billing", "|billing")
BROKEN = "107|dave|cpu|FAILED|1:0|yesterday|x|y|1|1|1|00:01||\n108|too|few\n999.batch|||COMPLETED|0:0|%s09:00:00|x|x|1||1|00:01|1K|\n" % DAY


@pytest.fixture
def site(tmp_path):
    """A recorded state and the accounting beside it."""
    (tmp_path / "state.json").write_text(json.dumps(RECORDED["state"]))
    (tmp_path / "sacct.txt").write_text("%s\n%s%s" % (HEADER, ROWS, BROKEN))
    return tmp_path


def server(folder, user=None):
    source = qtop_mcp.mcp.StateSource((), str(folder / "state.json"), user=user)
    return qtop_mcp.mcp.Server(source, jobs=qtop_mcp.mcp.FinishedSource(str(folder / "sacct.txt"), user))


def ask(running, **arguments):
    answer = running.call_tool({"name": "finished_jobs", "arguments": arguments})
    if not answer["isError"]:
        pytest.importorskip("jsonschema").Draft202012Validator(qtop_mcp.mcp.output_schema("finished_jobs")).validate(answer["structuredContent"])
    return answer.get("structuredContent") or answer["content"][0]["text"]


def test_a_finished_job_shows_what_it_used(site):
    result = ask(server(site), job_id="100")
    assert result["source"] == {"kind": "accounting", "backend": "slurm"} and result["collected_at"] is None and result["file_modified_at"].endswith("Z")
    (job,) = result["jobs"]
    assert (job["ended_by"], job["exit_status"], job["cpu_efficiency"], job["accelerators"], job["time_limit_seconds"]) == ("success", 0, 0.5, 2, 7200)
    assert (job["memory_allocated_bytes"], job["peak_task_memory_bytes"]) == (64 * 1024**3, 3 * 1024**3 // 2)  # the highest step, not their sum


def test_each_end_has_its_cause_and_unknown_figures_are_left_out(site):
    jobs = ask(server(site))["jobs"]
    assert [(job["id"], job["ended_by"]) for job in jobs] == [
        ("104", "success"),
        ("101", "limit"),
        ("100", "success"),
        ("104", "site"),  # its first run: requeued after the node failed
        ("103_2", "limit"),
        ("103_1", "program"),
        ("102", "cancelled"),
    ]
    by_id = {job["id"]: job for job in jobs}
    assert "peak_task_memory_bytes" not in by_id["101"]  # 8192 of what?
    assert by_id["101"]["cpu_efficiency"] == round((26 * 3600 + 0.5) / 28800, 3)
    assert not {"started_at", "cpu_efficiency", "time_limit_seconds", "memory_allocated_bytes"} & set(by_id["102"])
    assert by_id["103_1"]["exit_status"] == 3 and by_id["103_2"]["signal"] == 125 and "signal" not in by_id["103_1"]


def test_unreadable_records_are_counted_and_unfinished_jobs_are_not_listed(site):
    result = ask(server(site))
    assert result["unreadable_records"] == 3 and result["matched"] == 7


def test_jobs_are_found_by_array_user_and_cause(site):
    running = server(site)
    assert [job["id"] for job in ask(running, job_id="103")["jobs"]] == ["103_2", "103_1"]
    assert ask(running, user="bob")["matched"] == 2 and ask(running, ended_by="limit", limit=1)["truncated"] is True
    assert "may still run" in ask(running, job_id="105") and "may still run" in ask(running, job_id="10")


def test_one_user_sees_only_own_finished_jobs(site):
    running = server(site, user="bob")
    assert {job["user"] for job in ask(running)["jobs"]} == {"bob"}
    assert "no finished job" in ask(running, job_id="100")


def test_a_rewritten_file_is_read_again_and_a_foreign_one_refused(site):
    running = server(site)
    assert ask(running)["matched"] == 7
    (site / "sacct.txt").write_text(HEADER + "\n")
    os.utime(str(site / "sacct.txt"), (1, 1))
    assert ask(running)["matched"] == 0
    (site / "sacct.txt").write_text("JobID|State\n1|COMPLETED\n")
    assert finished.COMMAND in ask(running)


def test_the_tool_is_offered_only_with_a_file_and_job_status_points_to_it(site):
    running, plain = server(site), qtop_mcp.mcp.Server(qtop_mcp.mcp.StateSource((), str(site / "state.json")))
    assert "finished_jobs" in [entry["name"] for entry in running.list_tools({})["tools"]]
    assert "finished_jobs" not in [entry["name"] for entry in plain.list_tools({})["tools"]] and "--finished" in ask(plain)
    asked = {"name": "job_status", "arguments": {"job_id": "100"}}
    assert "finished_jobs" in running.call_tool(asked)["content"][0]["text"] and "finished_jobs" not in plain.call_tool(asked)["content"][0]["text"]


def test_names_are_not_shown_beside_masked_ones(site):
    with pytest.raises(SystemExit):
        qtop_mcp.main(["serve", "--finished", str(site / "sacct.txt"), "--", "-b", "demo", "-A"])


def test_the_readme_shows_the_command_whose_output_is_read():
    readme = os.path.join(os.path.dirname(os.path.abspath(__file__)), "README.md")
    with open(readme, encoding="utf-8") as stream:
        assert finished.COMMAND in stream.read().splitlines()


def test_an_unknown_number_of_cpus_is_not_zero():
    row = "5|u|p|COMPLETED|0:0|2026-12-22T12:00:00|2026-12-22T12:00:00|2026-12-22T13:00:00|3600|60|%s|00:10:00||"
    text = "\n".join(["|".join(finished.FIELDS), row % "", row % "0"])
    assert [job.get("cpus") for job in finished.read(text)[0]] == [None, 0]
