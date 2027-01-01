"""PROTOTYPE: what became of finished Slurm jobs, read from a file that holds the output of COMMAND.

Written from Slurm's documentation and tried on made-up output only. Once real output confirms it, it belongs
in qtop, beside qtop_py.audit, which reads sacct as well. It runs nothing: a cron job writes the file.
"""

import re
import time
from collections import OrderedDict
from typing import Any, Dict, List, Mapping, Optional, Tuple

FIELDS = ("JobID", "User", "Partition", "State", "ExitCode", "Submit", "Start", "End", "ElapsedRaw", "TimelimitRaw", "AllocCPUS", "TotalCPU", "MaxRSS", "AllocTRES")
# A job name or comment may hold the separator "|", so neither is asked for.
COMMAND = "TZ=UTC SLURM_TIME_FORMAT=standard sacct --allusers --duplicates --parsable2 --noconvert -S now-7days -E now -o %s" % ",".join(FIELDS)
OUTCOMES = ("success", "program", "limit", "cancelled", "site")
STATES: Dict[str, Tuple[str, str]] = {  # the states of a finished job: (what ended it, meaning)
    "COMPLETED": ("success", "It ended normally."),
    "FAILED": ("program", "Its own program or script ended with an error."),
    "TIMEOUT": ("limit", "It reached its time limit."),
    "DEADLINE": ("limit", "It reached its deadline."),
    "OUT_OF_MEMORY": ("limit", "A process needed more memory than the job was given."),
    "CANCELLED": ("cancelled", "Its user or an administrator cancelled it."),
    "PREEMPTED": ("site", "The scheduler ended it in favour of another job."),
    "NODE_FAIL": ("site", "A node it ran on failed."),
    "BOOT_FAIL": ("site", "Its nodes did not start."),
    "REVOKED": ("site", "Another cluster of the federation took it over."),
}
UNITS = {"K": 1, "M": 2, "G": 3, "T": 4, "P": 5}


def _utc(text: str) -> Optional[str]:
    if text in ("", "None", "Unknown"):
        return None
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.strptime(text, "%Y-%m-%dT%H:%M:%S"))


def _bytes(text: str) -> Optional[int]:
    """Return 2048K as bytes; None without a unit, as its meaning is not documented."""
    number = re.fullmatch(r"([0-9]{1,15}(?:[.][0-9]{1,6})?)([KMGTP])", text)
    return int(float(number.group(1)) * 1024 ** UNITS[number.group(2)]) if number else None


def _seconds(text: str) -> float:
    """Return [DD-[HH:]]MM:SS[.mmm] in seconds."""
    parts = re.fullmatch(r"(?:([0-9]{1,6})-)?(?:([0-9]{1,6}):)?([0-9]{1,2}):([0-9]{1,2}(?:[.][0-9]{1,6})?)", text)
    if not parts:
        raise ValueError("no duration")
    days, hours, minutes, seconds = (float(part or 0) for part in parts.groups())
    return ((days * 24 + hours) * 60 + minutes) * 60 + seconds


def _job(row: Mapping[str, str]) -> Optional[Dict[str, Any]]:
    """Return one finished job, without what sacct did not say; None while it is unfinished."""
    state = re.split(r"[ +]", row["State"], maxsplit=1)[0]  # "CANCELLED by 1001" and "CANCELLED+"
    ended = _utc(row["End"])
    if state not in STATES or ended is None:
        return None
    status, signal = (int(number) for number in row["ExitCode"].split(":"))
    elapsed, cpus = int(row["ElapsedRaw"]), int(row["AllocCPUS"]) if row["AllocCPUS"] else None
    tres = dict(pair.split("=", 1) for pair in row["AllocTRES"].split(",") if "=" in pair)
    limit = row["TimelimitRaw"]
    known = (
        ("id", row["JobID"]),
        ("user", row["User"]),
        ("queue", row["Partition"]),
        ("state", state),
        ("ended_by", STATES[state][0]),
        ("meaning", STATES[state][1]),
        ("exit_status", status),
        ("signal", signal or None),
        ("submitted_at", _utc(row["Submit"])),
        ("started_at", _utc(row["Start"])),
        ("ended_at", ended),
        ("elapsed_seconds", elapsed),
        ("time_limit_seconds", int(limit) * 60 if limit.isdigit() else None),
        ("cpus", cpus),
        ("cpu_efficiency", round(_seconds(row["TotalCPU"]) / (elapsed * cpus), 3) if elapsed and cpus and row["TotalCPU"] else None),
        ("accelerators", int(tres["gres/gpu"]) if tres.get("gres/gpu", "").isdigit() else None),
        ("memory_allocated_bytes", _bytes(tres.get("mem", ""))),
        ("peak_task_memory_bytes", None),
    )
    return OrderedDict((name, value) for name, value in known if value is not None)


def read(text: str) -> Tuple[List[Dict[str, Any]], int]:
    """Return the finished jobs in COMMAND's output, the last to end first, and how many records could not be read.

    A requeued job has one entry for each run. A step's row follows that of its job; only steps carry memory use.
    """
    lines = text.splitlines()
    if not lines or tuple(lines[0].split("|")) != FIELDS:
        raise ValueError("it must be the output of: " + COMMAND)
    jobs: List[Dict[str, Any]] = []
    current: Optional[Dict[str, Any]] = None  # the finished job whose steps may follow
    current_id, unreadable = None, 0
    for line in lines[1:]:
        try:
            fields = line.split("|")
            if len(fields) != len(FIELDS):
                raise ValueError("wrong number of fields")
            row = dict(zip(FIELDS, fields))
            job_id, _, step = row["JobID"].partition(".")
            if not step:
                current, current_id = None, job_id
                current = _job(row)
                if current is not None:
                    jobs.append(current)
            elif job_id != current_id:
                raise ValueError("a step without its job")
            elif current is not None:
                current["peak_task_memory_bytes"] = max(current.get("peak_task_memory_bytes", 0), _bytes(row["MaxRSS"]) or 0)
        except ValueError:
            unreadable += 1
    for job in jobs:
        if not job.get("peak_task_memory_bytes"):
            job.pop("peak_task_memory_bytes", None)  # nothing measured
    jobs.sort(key=lambda job: str(job["ended_at"]), reverse=True)
    return jobs, unreadable
