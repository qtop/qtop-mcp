"""Tests for audit_report: the same answer as qtop's command and function, over a directory fixed at start."""

import gzip
import json
import subprocess
import sys
from pathlib import Path

import pytest

import qtop_mcp
import qtop_mcp_server as mcp
import qtop_py
from qtop_py import audit

SCHEMA = Path(qtop_py.__file__).resolve().parents[1] / "schema/audit-report.schema.json"
GPU = {"type": "a100", "mig_profile": None, "parent_gpu_uuid": None}
STATE = {
    "jobs": [{"id": "7", "user": "alice", "state": "R", "queue": "gpu"}],
    "queues": [],
    "nodes": [
        {
            "domainname": "n1",
            "np": 4,
            "state": "b",
            "qname": ["gpu"],
            "core_job_map": {"0": "7"},
            "gpu_configured": [dict(GPU, count=2, device_indices=[0, 1])],
            "gpu_used": [dict(GPU, count=1, device_indices=[0])],
            "gpu_bindings": [dict(GPU, count=1, device_indices=[0], job_id="7")],
        }
    ],
}
SACCT = "JobID|User|Partition|State|Start|End|AllocTRES|NodeList\n7|alice|gpu|RUNNING|2026-12-22T09:00:00|Unknown|cpu=1,gres/gpu=%d|n1\n"


@pytest.fixture
def recorded(tmp_path):
    """Three samples ten minutes apart, one file nobody can read, and sacct's view with one GPU too many."""
    directory = tmp_path / "states"
    directory.mkdir()
    for minute in (0, 10, 20):
        saved = {"scheduler": "slurm", "observed_utc": ["2026-12-22T12:%02d:00Z" % minute, "2026-12-22T12:%02d:02Z" % minute], "state": STATE}
        (directory / ("qtop_state_20261222T12%02d00_pid1_x.json.gz" % minute)).write_bytes(gzip.compress(json.dumps(saved).encode()))
    (directory / "qtop_state_20261222T123000_pid1_x.json.gz").write_bytes(b"not gzip")
    (tmp_path / "sacct.txt").write_text(SACCT % 2)
    return str(directory), str(tmp_path / "sacct.txt")


def call(capsys, *argv):
    code = qtop_mcp.main(["call", "audit_report"] + list(argv))
    return code, json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("users", (False, True))
def test_the_command_the_function_and_mcp_give_the_same_report(capsys, recorded, users):
    directory, sacct = recorded
    command = [sys.executable, "-m", "qtop_py.audit", directory, "--sacct", sacct] + ["--users"] * users
    printed = subprocess.run(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=False).stdout
    code, answer = call(capsys, "--audit-dir", directory, "--sacct", sacct, *["--audit-users"] * users)
    report = answer["structuredContent"]["report"]
    assert code == 0 and report == json.loads(printed) == json.loads(json.dumps(audit.report([directory], SACCT=sacct, NAME_USERS=users)))
    assert report["usage"][0]["user"] == ("alice" if users else "user1") and report["usage"][0]["device_hours"] > 0.3
    assert [found["problem"] for found in report["sacct"]["findings"]] == ["gpus"] and len(report["skipped"]) == 1
    assert report["evidence"]["independently_verified"] is False


def test_a_report_matches_its_schemas_and_never_looks_fresh(capsys, recorded):
    jsonschema = pytest.importorskip("jsonschema")
    result = call(capsys, "limit=2", "max_gap=60", "--audit-dir", recorded[0])[1]["structuredContent"]
    jsonschema.Draft202012Validator(mcp.output_schema("audit_report")).validate(result)
    if SCHEMA.exists():
        jsonschema.Draft202012Validator(json.loads(SCHEMA.read_text())).validate(result["report"])
    assert result["collected_at"] == "2026-12-22T12:20:02Z" and result["staleness_seconds"] > 86400
    assert result["source"] == {"kind": "scheduler", "backend": "slurm"}
    assert (len(result["report"]["samples"]), result["samples_total"], result["truncated"]) == (2, 3, True)
    assert len(result["report"]["gaps"]) == 2  # ten minutes are more than max_gap


def test_the_directory_is_fixed_when_the_server_starts(capsys, recorded, tmp_path):
    code, answer = call(capsys)
    assert code == 2 and "--audit-dir" in answer["content"][0]["text"]
    for argument in ("directory", "sacct", "paths"):
        code, answer = call(capsys, "%s=/etc" % argument, "--audit-dir", recorded[0])
        assert code == 2 and "unknown arguments" in answer["content"][0]["text"]
    (tmp_path / "empty").mkdir()
    code, answer = call(capsys, "--audit-dir", str(tmp_path / "empty"))
    assert code == 6 and "no usable samples" in answer["content"][0]["text"]


@pytest.mark.parametrize(
    "argv",
    (
        ["--sacct", "x"],
        ["--audit-users"],
        ["--audit-dir", "x", "--me"],
        ["--user", "a", "--", "-A"],
        ["--audit-dir", "x", "--", "-A"],
        ["--audit-dir", "x", "--", "-GA"],
        ["--audit-dir", "x", "--", "--anon"],
    ),
)
def test_options_that_do_not_fit_together_are_refused(capsys, argv):
    with pytest.raises(SystemExit) as stopped:
        qtop_mcp.main(["call", "audit_report"] + argv)
    assert stopped.value.code == 2


def test_an_option_that_masks_nothing_is_accepted(capsys, recorded):
    assert call(capsys, "--audit-dir", recorded[0], "--", "-b", "slurm", "--account-totals")[0] == 0


def test_only_a_server_with_a_directory_offers_the_tool(recorded):
    offered = {audits is not None: [t["name"] for t in mcp.Server(mcp.StateSource(), audits).methods["tools/list"]({})["tools"]] for audits in (None, mcp.AuditSource(recorded[0]))}
    assert "audit_report" in offered[True] and "audit_report" not in offered[False]
