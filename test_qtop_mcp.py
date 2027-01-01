"""Tests for the qtop-mcp command, on qtop's simulated demo cluster."""

import ast
import gzip
import io
import json
import sys

import pytest

import qtop_mcp

DEMO = ["--", "-b", "demo"]


def run(capsys, *argv):
    code = qtop_mcp.main(list(argv))
    return code, capsys.readouterr().out


def test_tools_lists_what_the_server_offers(capsys):
    code, output = run(capsys, "tools")
    assert code == 0 and [tool["name"] for tool in json.loads(output)] == list(qtop_mcp.mcp.TOOLS)


def test_call_prints_the_same_result_as_the_server(capsys, monkeypatch):
    code, output = run(capsys, "call", "list_nodes", "tier=partial", "limit=2", *DEMO)
    result = json.loads(output)["structuredContent"]
    assert code == 0 and len(result["nodes"]) == 2 and {node["tier"] for node in result["nodes"]} == {"partial"}
    request = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "list_nodes", "arguments": {"tier": "partial", "limit": 2}}}

    class Stream:
        def __init__(self, data=b""):
            self.buffer = io.BytesIO(data)

    out = Stream()
    monkeypatch.setattr(sys, "stdin", Stream(json.dumps(request).encode() + b"\n"))
    monkeypatch.setattr(sys, "stdout", out)
    assert qtop_mcp.main(["serve"] + DEMO) == 0
    assert set(json.loads(out.buffer.getvalue())["result"]) == set(json.loads(output))


@pytest.mark.parametrize(
    "argv",
    (
        ["call", "nope"],
        ["call", "list_nodes", "tier"],
        ["call", "list_nodes", "limit=many"],
        ["call", "list_nodes", "--cache-ttl", "nan"],
        ["serve", "--input", "x", "--", "-b", "slurm", "-w"],
        [],
    ),
)
def test_wrong_usage_exits_with_2(argv, capsys):
    try:
        code = qtop_mcp.main(argv)
    except SystemExit as error:
        code = error.code
    assert code == 2 and capsys.readouterr().out == ""


def test_an_argument_outside_the_schema_is_a_tool_error(capsys):
    code, output = run(capsys, "call", "list_nodes", "tier=busy", *DEMO)
    assert code == 2 and json.loads(output)["isError"] is True


@pytest.mark.parametrize(
    ("argv", "status"),
    (
        (["job_status", "job_id=none", *DEMO], 3),
        (["list_nodes", "--", "-b", "nosuch"], 4),
        (["list_nodes", "--timeout", "0.01", *DEMO], 5),
        (["list_nodes", "--input", "/nonexistent"], 6),
    ),
)
def test_each_kind_of_error_has_its_exit_status(capsys, monkeypatch, argv, status):
    monkeypatch.setattr(qtop_mcp.mcp, "GRACE", 0)  # the demo runs no scheduler command that could time out
    code, output = run(capsys, "call", *argv)
    failure = json.loads(output)["_meta"]["qtop/error"]
    assert code == status and qtop_mcp.mcp.KINDS[failure["kind"]] == (status, failure["retryable"])


def test_doctor_tries_every_tool_once_and_stops_asking_a_failing_scheduler(capsys, monkeypatch):
    code, output = run(capsys, "doctor", *DEMO)
    assert code == 0 and output.startswith("qtop: ") and output.count(" ok, ") == 6
    asked = []
    monkeypatch.setattr(qtop_mcp.mcp.StateSource, "_collect", lambda self: asked.append(1) or (_ for _ in ()).throw(qtop_mcp.mcp.ToolError("timeout", "too slow")))
    code, output = run(capsys, "doctor", *DEMO)
    assert (code, len(asked)) == (5, 1) and "timeout: too slow" in output


def test_config_starts_the_server_with_the_given_qtop_arguments(capsys):
    _, output = run(capsys, "config", "--", "-b", "slurm", "-A")
    assert json.loads(output)["mcpServers"]["qtop"] == {"type": "stdio", "command": "qtop-mcp", "args": ["serve", "--", "-b", "slurm", "-A"]}


def test_config_keeps_every_option_and_makes_paths_absolute(capsys, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    options = ["--input", "states", "--cache-ttl", "60", "--timeout", "5", "--me"]
    _, output = run(capsys, "config", *options)
    absolute = str(tmp_path / "states")
    assert json.loads(output)["mcpServers"]["qtop"]["args"] == ["serve", "--input", absolute, *options[2:]]
    _, output = run(capsys, "config", "--audit-dir", "a", "--sacct", "b", "--audit-users")
    assert json.loads(output)["mcpServers"]["qtop"]["args"] == ["serve", "--audit-dir", str(tmp_path / "a"), "--sacct", str(tmp_path / "b"), "--audit-users"]


def test_config_speaks_each_clients_format_and_quotes_for_ssh(capsys):
    _, output = run(capsys, "config", "--client", "codex", "--user", 'a "b"')
    assert output == '[mcp_servers.qtop]\ncommand = "qtop-mcp"\nargs = ["serve", "--user", "a \\"b\\""]\n'
    _, output = run(capsys, "config", "--client", "opencode", "--ssh", "login", "--input", "a b; id", "--me")
    entry = json.loads(output)["mcp"]["servers"]["qtop"]
    assert entry["type"] == "local" and entry["command"] == ["ssh", "-T", "-o", "BatchMode=yes", "login", "qtop-mcp serve --input 'a b; id' --me"]
    with pytest.raises(SystemExit):
        run(capsys, "config", "--ssh", "-oProxyCommand=id")


JOBS = [
    {"id": "1", "user": "alice", "state": "PD", "queue": "q", "submit_time": 1000, "reason": "Priority"},
    {"id": "2", "user": "alice", "state": "PD", "queue": "q", "submit_time": 90000},
    {"id": "3", "user": "alice", "state": "PD", "queue": "q"},
    {"id": "4", "user": "alice", "state": "R", "queue": "q", "submit_time": 1000},
]
NODES = [{"domainname": "n1", "np": "1", "state": "d", "qname": ["q"], "core_job_map": {"0": "4"}, "reason": "bad fan", "reason_time": 1000}]


@pytest.fixture
def recorded(tmp_path):
    def write(state, **fields):
        path = tmp_path / "qtop_state_x.json.gz"
        path.write_bytes(gzip.compress(json.dumps(dict(state=state, **fields)).encode()))
        return ["--input", str(path)]

    return write


STATE = {"jobs": JOBS, "nodes": NODES, "queues": []}


def test_min_wait_lists_the_jobs_that_wait_that_long_at_the_time_of_collection(capsys, recorded):
    source = recorded(STATE, observed_utc=["1970-01-02T01:00:00Z", "1970-01-02T01:00:01Z"])  # second 90000
    code, output = run(capsys, "call", "list_jobs", "min_wait=3600", *source)
    (job,) = json.loads(output)["structuredContent"]["jobs"]
    assert code == 0 and (job["id"], job["reason"], job["submitted_at"]) == ("1", "Priority", "1970-01-01T00:16:40Z")
    _, output = run(capsys, "call", "list_nodes", *source)
    (node,) = json.loads(output)["structuredContent"]["nodes"]
    assert (node["reason"], node["reason_since"]) == ("bad fan", "1970-01-01T00:16:40Z")


def test_min_wait_is_refused_when_the_time_of_collection_is_unknown(capsys, recorded):
    code, output = run(capsys, "call", "list_jobs", "min_wait=1", *recorded(STATE))
    assert code == 6 and "time of collection" in json.loads(output)["content"][0]["text"]
    assert run(capsys, "call", "list_jobs", *recorded(STATE))[0] == 0


def test_only_documented_functions_of_qtop_are_used():
    tree = ast.parse(open(qtop_mcp.mcp.__file__, encoding="utf-8").read())
    imports = {(node.module, alias.name) for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module.startswith("qtop_py") for alias in node.names}
    documented = {"qtop_py": ("__version__", "audit", "metrics"), "qtop_py.core_api": ("anonymize_state", "validate_cluster_state")}
    documented["qtop_py.metrics"] = ("TIERS", "find_backend", "node_tier")
    assert imports == {(module, name) for module, names in documented.items() for name in names}
