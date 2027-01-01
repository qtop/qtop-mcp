"""Tests for why a job waits, and where another one would fit."""

import json

import pytest

import qtop_mcp_reasons as reasons
import qtop_mcp_server as mcp
from test_benchmark import RECORDED

EXAMPLES = {
    "Priority": ("priority", "time"),
    "Resources": ("resources", "time"),
    "Licenses": ("resources", "time"),
    "Dependency": ("dependency", "time"),
    "DependencyNeverSatisfied": ("dependency", "user"),
    "JobHeldUser": ("held", "user"),
    "JobHeldAdmin": ("held", "administrator"),
    "BeginTime": ("schedule", "time"),
    "JobArrayTaskLimit": ("limit", "time"),
    "QOSMaxGRESPerUser": ("limit", "time"),
    "QOSMaxJobsPerUserLimit": ("limit", "time"),
    "AssocGrpCPURunMinutesLimit": ("limit", "time"),
    "AssocGrpGRES": ("limit", "time"),
    "MaxGRESPerAccount": ("limit", "time"),
    "AssocGrpCPUMinutesLimit": ("budget", "administrator"),
    "QOSGrpBillingMinutes": ("budget", "administrator"),
    "AssocMaxCpuMinutesPerJobLimit": ("request", "user"),
    "QOSMaxWallDurationPerJobLimit": ("request", "user"),
    "QOSMinGRES": ("request", "user"),
    "PartitionTimeLimit": ("request", "user"),
    "BadConstraints": ("request", "user"),
    "PartitionDown": ("partition", "administrator"),
    "ReqNodeNotAvail, UnavailableNodes:n[1-2]": ("nodes", "administrator"),
    "ReqNodeNotAvail,_UnavailableNodes:n1": ("nodes", "administrator"),
    "Nodes required for job are DOWN, DRAINED or reserved for jobs in higher priority partitions": ("nodes", "administrator"),
    "Prolog": ("starting", "time"),
}


@pytest.mark.parametrize("reason", EXAMPLES)
def test_a_reason_names_its_cause_and_who_can_clear_it(reason):
    found = reasons.explain(reason)
    assert (found["cause"], found["cleared_by"]) == EXAMPLES[reason]


def test_an_unknown_reason_stays_unexplained_and_every_cause_occurs():
    assert [reasons.explain(text) for text in ("", "ask bob", "Priorityx", "Nodes held by bob", "42")] == [None] * 5
    assert {row[1] for row in reasons.CODES} == set(reasons.CAUSES)


def _server(tmp_path, scheduler="slurm", **changes):
    path = tmp_path / "state.json"
    path.write_text(json.dumps(dict(RECORDED["state"], **changes)))
    return mcp.Server(mcp.StateSource(["-b", scheduler], state_file=str(path), max_age=0))


def _ask(server, tool, **arguments):
    answer = server.call_tool({"name": tool, "arguments": arguments})
    if not answer["isError"]:
        pytest.importorskip("jsonschema").Draft202012Validator(mcp.output_schema(tool)).validate(answer["structuredContent"])
    return answer.get("structuredContent") or answer["_meta"]["qtop/error"]["kind"]


def test_a_waiting_slurm_job_is_explained_and_another_schedulers_is_not(tmp_path):
    assert _ask(_server(tmp_path), "job_status", job_id="2")["waiting"]["explanation"]["cause"] == "priority"
    assert "explanation" not in _ask(_server(tmp_path), "job_status", job_id="3")["waiting"]  # no reason given
    assert "explanation" not in _ask(_server(tmp_path, "pbs"), "job_status", job_id="2")["waiting"]


def _gpus(name, count):
    return {"type": name, "mig_profile": None, "parent_gpu_uuid": None, "device_indices": None, "count": count}


def _node(name, used, state="-", **fields):
    return dict({"domainname": name, "np": 8, "state": state, "qname": ["gpu"], "core_job_map": {str(core): "1" for core in range(used)}}, **fields)


NODES = [
    _node("roomy", 0, gpu_used=[], gpu_configured=[_gpus("a100", 4)]),
    _node("tight", 4, gpu_configured=[_gpus("a100", 4)], gpu_used=[_gpus("a100", 2)]),
    _node("untyped", 4, gpu_configured=[_gpus("a100", 2)], gpu_used=[_gpus(None, 1)]),
    _node("no-cpus", 8, gpu_configured=[_gpus("a100", 4)]),
    _node("down", 0, state="d", gpu_configured=[_gpus("a100", 4)]),
    _node("plain", 0, qname=["cpu"]),
    _node("mixed", 0, gpu_used=[], gpu_configured=[_gpus("a100", 1), _gpus("h100", 1)]),
]


def test_capacity_names_the_tightest_fit_first(tmp_path):
    server = _server(tmp_path, nodes=NODES)

    def fits(**arguments):
        return [node["name"] for node in _ask(server, "find_capacity", **arguments)["nodes"]]

    assert fits(accelerators=2) == ["tight", "roomy"]  # not mixed: two devices of different types
    assert fits(accelerators=2, cpus=5) == ["roomy"]
    assert fits(accelerators=1, accelerator_type="h100") == ["mixed"]
    assert fits(queue="cpu") == ["plain"]
    found = _ask(server, "find_capacity", accelerators=8)
    assert found["matched"] == 0 and found["largest_free_on_one_node"] == {"cpus": 8, "accelerators": 4} and found["waiting_jobs"] == 2
    assert _ask(server, "find_capacity", queue="nope") == "not_found"
    assert "unknown" in _ask(server, "find_capacity", accelerators=1, queue="cpu")["note"]
