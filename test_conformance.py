"""Run conformance/cases.json against a server over stdio: this one, or the command in QTOP_MCP_COMMAND, whatever its language."""

import gzip
import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
SUITE = json.loads((HERE / "conformance/cases.json").read_text(encoding="utf-8"))
COMMAND = shlex.split(os.environ.get("QTOP_MCP_COMMAND", "")) or [sys.executable, str(HERE / "qtop_mcp.py")]
END = {"jsonrpc": "2.0", "id": "end of case", "method": "ping"}


@pytest.fixture(scope="module")
def answers(tmp_path_factory):
    """Each case's answer, or None: a ping after every case shows where its answers end."""
    path = tmp_path_factory.mktemp("conformance") / "recorded.json.gz"
    path.write_bytes(gzip.compress(json.dumps(SUITE["recorded"]).encode()))
    lines = []
    for case in SUITE["cases"]:
        lines += [case["send"] if isinstance(case["send"], str) else json.dumps(case["send"]), json.dumps(END)]
    ran = subprocess.run(COMMAND + ["serve", "--input", str(path)], input="\n".join(lines) + "\n", stdout=subprocess.PIPE, universal_newlines=True, timeout=60, check=True)
    found, answer = [], None
    for line in ran.stdout.splitlines():
        message = json.loads(line)
        if message.get("id") == END["id"]:
            found, answer = found + [answer], None
        else:
            assert answer is None, "two answers to one line"
            answer = message
    assert len(found) == len(SUITE["cases"])
    return found


def differences(expected, actual, where="answer"):
    if isinstance(expected, dict) and isinstance(actual, dict):
        return [found for key in expected for found in differences(expected[key], actual.get(key, "missing"), "%s.%s" % (where, key))]
    if isinstance(expected, list) and isinstance(actual, list) and len(expected) == len(actual):
        return [found for index, pair in enumerate(zip(expected, actual)) for found in differences(*pair, "%s[%d]" % (where, index))]
    return [] if expected == actual and type(expected) is type(actual) else ["%s: expected %r, got %r" % (where, expected, actual)]


@pytest.mark.parametrize("number", range(len(SUITE["cases"])), ids=[case["name"] for case in SUITE["cases"]])
def test_case(answers, number):
    assert differences(SUITE["cases"][number]["expect"], answers[number]) == []
