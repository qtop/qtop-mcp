"""Score qtop's audit: inject one known fault at a time into recorded states or their accounting, and count what it finds.

python benchmark.py STATE.json ...    takes qtop -E exports or recorded qtop_state_*.json.gz files from Slurm

Each state is sampled three times, ten minutes apart, against sacct output made to agree with it. Every fault then goes
to several jobs, one per run. A finding of the expected kind about that job is a hit; any other finding is a false
alarm. BLIND faults are those the audit cannot see by design: its score there must stay at none. MAYBE: depends on
the qtop version and on how much the state says, so any score will do. Only qtop's
documented audit.report() is used.
"""

import argparse
import copy
import gzip
import json
import random
import re
import sys
import tempfile
from collections import OrderedDict
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from qtop_py import audit

FIELDS = ("JobID", "User", "Partition", "State", "Start", "End", "AllocTRES", "NodeList")
TIMES = ("12:00:00", "12:10:00", "12:20:00")
DAY = "2026-12-22T"
GHOST = "990000001"  # a job that no sample lists
Row = Dict[str, str]
Case = Tuple[Dict[str, Any], "OrderedDict[str, Row]"]  # a state, and the accounting record of each running job


def _holdings(state: Mapping[str, Any]) -> Tuple[Dict[str, List[str]], Dict[str, int]]:
    """Return the nodes and the number of GPUs of each job; Slurm counts a MIG slice as one."""
    nodes: Dict[str, List[str]] = {}
    gpus: Dict[str, int] = {}
    for node in state["nodes"]:
        bindings = node.get("gpu_bindings") or []
        for job_id in OrderedDict.fromkeys(list(node.get("slurm_job_ids") or []) + list(node["core_job_map"].values()) + [b["job_id"] for b in bindings]):
            nodes.setdefault(job_id, []).append(node["domainname"])
        for binding in bindings:
            gpus[binding["job_id"]] = gpus.get(binding["job_id"], 0) + (binding["count"] if binding.get("kind", "gpu") == "gpu" else 0)
    for job in state["jobs"]:  # without bindings, the job's own allocation says it
        match = re.search(r"(?:^|,)gres/gpu=([0-9]+)", job.get("slurm_tres_alloc") or "")
        if match:
            gpus.setdefault(job["id"], int(match.group(1)))
    return nodes, gpus


def agreeing(state: Dict[str, Any]) -> Case:
    """Return the state with accounting that says the same of every running job."""
    nodes, gpus = _holdings(state)
    rows: "OrderedDict[str, Row]" = OrderedDict()
    for job in state["jobs"]:
        if job["state"] == "R":
            tres = "cpu=1,gres/gpu=%d" % gpus.get(job["id"], 0)
            values = (job["id"], job["user"], job["queue"], "RUNNING", DAY + "09:00:00", "Unknown", tres, ",".join(nodes.get(job["id"], [])))
            rows[job["id"]] = dict(zip(FIELDS, values))
    return state, rows


def _set(field: str, change: Callable[[str], str]) -> Callable[[Case, str], None]:
    def inject(case: Case, job_id: str) -> None:
        case[1][job_id][field] = change(case[1][job_id][field])

    return inject


def _add_gpus(extra: int) -> Callable[[str], str]:
    return lambda tres: "cpu=1,gres/gpu=%d" % (int(tres.rsplit("=", 1)[1]) + extra)


def _ghost(case: Case, job_id: str) -> None:
    case[1][GHOST] = dict(case[1][job_id], JobID=GHOST)


def _other_model(case: Case, job_id: str) -> None:
    """Accounting names another GPU model than the scheduler."""
    case[1][job_id]["AllocTRES"] += ",gres/gpu:other=%s" % case[1][job_id]["AllocTRES"].rsplit("=", 1)[1]


def _both_wrong(case: Case, job_id: str) -> None:
    """Scheduler and accounting name the same wrong user, as accounting repeats what the scheduler said."""
    case[1][job_id]["User"] = "somebody"
    next(job for job in case[0]["jobs"] if job["id"] == job_id)["user"] = "somebody"


FAULTS: "OrderedDict[str, Tuple[Optional[str], Callable[[Case, str], Any]]]" = OrderedDict(
    [
        ("record missing", ("not in sacct", lambda case, job_id: case[1].pop(job_id))),
        ("record of a job never seen", ("not in sample", _ghost)),
        ("ended before the samples", ("sacct says not running", _set("End", lambda _: DAY + "11:00:00"))),
        ("ended between two samples", ("sacct says not running", _set("End", lambda _: DAY + "12:05:00"))),
        ("another user", ("user", _set("User", lambda user: user + "x"))),
        ("another partition", ("partition", _set("Partition", lambda name: name + "x"))),
        ("one GPU more", ("gpus", _set("AllocTRES", _add_gpus(1)))),
        ("all GPUs missing", ("gpus", _set("AllocTRES", lambda _: "cpu=1,gres/gpu=0"))),
        ("one node fewer", ("nodes", _set("NodeList", lambda nodes: nodes.partition(",")[2]))),
        ("MAYBE another GPU model", ("gpu models", _other_model)),
        ("BLIND more CPUs than allocated", (None, _set("AllocTRES", lambda tres: tres.replace("cpu=1,", "cpu=999,")))),
        ("BLIND the same wrong user in both sources", (None, _both_wrong)),
    ]
)


def findings(case: Case) -> List[Tuple[str, str]]:
    """Return (job, problem) of each finding of the audit."""
    state, rows = case
    with tempfile.TemporaryDirectory(prefix="qtop-benchmark-") as name:
        folder = Path(name)
        for clock in TIMES:
            saved = {"scheduler": "slurm", "observed_utc": [DAY + clock + "Z"] * 2, "state": state}
            (folder / ("qtop_state_%s.json.gz" % clock.replace(":", ""))).write_bytes(gzip.compress(json.dumps(saved).encode("utf-8"), 1))
        lines = ["|".join(FIELDS)] + ["|".join(row[field] for field in FIELDS) for row in rows.values()]
        (folder / "sacct.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
        report = audit.report([name], SACCT=str(folder / "sacct.txt"), NAME_USERS=True)
    # Where a trace does not say how many GPUs a job has, a newer qtop lists that as not compared.
    return [(found["job"], found["problem"]) for found in report["sacct"]["findings"] + report["sacct"].get("not_compared", [])]


def score(states: Sequence[Dict[str, Any]], jobs_per_state: int = 5, seed: int = 1) -> "OrderedDict[str, Dict[str, int]]":
    """Return {fault: {injected, found, false_alarms}}, with the runs without a fault under "none"."""
    chosen = random.Random(seed)  # nosec B311 - picks test jobs, no secret
    scores = OrderedDict((name, {"injected": 0, "found": 0, "false_alarms": 0}) for name in ["none"] + list(FAULTS))
    for state in sorted(states, key=lambda state: json.dumps(state, sort_keys=True)):  # the same jobs for any order of the files
        clean = agreeing(state)
        scores["none"]["false_alarms"] += len(findings(clean))
        ids = sorted(clean[1])
        for name, (expected, inject) in FAULTS.items():
            for job_id in chosen.sample(ids, min(jobs_per_state, len(ids))):
                case = copy.deepcopy(clean)
                inject(case, job_id)
                if case == clean:
                    continue  # nothing to take away, such as the GPUs of a job without any
                named = {job_id, GHOST} if name == "record of a job never seen" else {job_id}
                reported = findings(case)
                hits = [found for found in reported if found[0] in named and (expected is None or found[1] == expected)]
                scores[name]["injected"] += 1
                scores[name]["found"] += bool(hits)
                scores[name]["false_alarms"] += len(reported) - len(hits)
    return scores


def load(path: str) -> Dict[str, Any]:
    """Return the cluster state in an export or a recorded state."""
    content = Path(path).read_bytes()
    saved = json.loads(gzip.decompress(content) if path.endswith(".gz") else content)
    return dict(saved.get("state", saved))


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Print the scores; return 1 if the audit missed a fault it should find, found one it cannot see, or raised a false alarm."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("states", nargs="+", metavar="STATE")
    parser.add_argument("--jobs", type=int, default=5, help="jobs per state and fault (default 5)")
    parser.add_argument("--json", action="store_true", help="print the scores as JSON")
    args = parser.parse_args(argv)
    scores = score([load(path) for path in args.states], args.jobs)
    if args.json:
        print(json.dumps(scores, indent=1))
    else:
        print("%-46s %8s %6s %13s" % ("fault", "injected", "found", "false alarms"))
        for name, row in scores.items():
            print("%-46s %8d %6d %13d" % (name, row["injected"], row["found"], row["false_alarms"]))
    wrong = [name for name, row in scores.items() if not name.startswith("MAYBE") and row["found"] != (0 if name.startswith("BLIND") else row["injected"])]
    return int(bool(wrong) or any(row["false_alarms"] for row in scores.values()))


if __name__ == "__main__":
    sys.exit(main())
