"""Every scheduler trace of the qtop checkout: each tool answers within its schema, as qtop's own server does, and the audit is scored."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import benchmark
import qtop_mcp_server as mcp
import qtop_py
import qtop_py.mcp as builtin

ROOT = Path(qtop_py.__file__).resolve().parents[1]
FOLDERS = sorted(path for path in ROOT.glob("tests/plugins/*_samples/*") if path.is_dir() and path.name not in ("contrib", "generated"))
TRACES = [(path.parent.name[: -len("_samples")], path) for path in FOLDERS] + [(name, ROOT / "qtop_py/contrib") for name in ("oar", "pbs", "sge") if FOLDERS]


@pytest.mark.parametrize("backend, folder", TRACES, ids=["%s-%s" % (backend, folder.name) for backend, folder in TRACES])
def test_a_trace_gives_valid_answers_and_an_audit_without_mistakes(tmp_path, backend, folder):
    jsonschema = pytest.importorskip("jsonschema")
    command = [sys.executable, "-m", "qtop_py.qtop", "-b", backend, "-s", str(folder), "-E", "-O", "-o", "savepath=" + str(tmp_path)]
    subprocess.run(command, env=dict(os.environ, HOME=str(tmp_path)), stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, check=True)
    path = str(next(tmp_path.glob("qtop_json_*.json")))
    ours = mcp.Server(mcp.StateSource(["-b", backend], path))
    job = json.loads(Path(path).read_text())["jobs"][0]["id"]
    for name in (name for name in mcp.TOOLS if name not in mcp.OPTIONS):
        request = {"name": name, "arguments": {"job_id": job} if name == "job_status" else {}}
        result = ours.call_tool(request)
        assert not result["isError"], result["content"][0]["text"]
        jsonschema.Draft202012Validator(mcp.output_schema(name)).validate(result["structuredContent"])
        if hasattr(builtin, "Server") and name in ("cluster_summary", "job_status"):  # until qtop hands over to this package; the other two have gained fields
            expected = builtin.Server(builtin.StateSource(["-b", backend], path)).call_tool(request)["structuredContent"]
            assert all(result["structuredContent"][key] == value for key, value in expected.items() if key not in ("waiting", "max_age_seconds"))
    if backend.startswith("slurm"):
        assert benchmark.main([path]) == 0
