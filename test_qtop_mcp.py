"""Tests for the qtop-mcp command, on qtop's simulated demo cluster."""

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


@pytest.mark.parametrize("argv", (["call", "nope"], ["call", "list_nodes", "tier"], ["call", "list_nodes", "limit=many"], ["serve", "--input", "x"] + DEMO, []))
def test_wrong_usage_exits_with_2(argv, capsys):
    try:
        code = qtop_mcp.main(argv)
    except SystemExit as error:
        code = error.code
    assert code == 2 and capsys.readouterr().out == ""


def test_an_argument_outside_the_schema_is_a_tool_error(capsys):
    code, output = run(capsys, "call", "list_nodes", "tier=busy", *DEMO)
    assert code == 1 and json.loads(output)["isError"] is True


def test_config_starts_the_server_with_the_given_qtop_arguments(capsys):
    _, output = run(capsys, "config", "--", "-b", "slurm", "-A")
    assert json.loads(output)["mcpServers"]["qtop"] == {"command": "qtop-mcp", "args": ["serve", "--", "-b", "slurm", "-A"]}
