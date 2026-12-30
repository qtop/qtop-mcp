"""What Slurm's reason codes for a waiting job mean, and who can do something about it.

The codes are those of https://slurm.schedmd.com/job_reason_codes.html (Slurm 26.11). An unknown one stays
unexplained: the raw reason is in the job's record.
"""

import re
from collections import OrderedDict
from typing import Dict, Optional, Tuple

TIME, USER, ADMIN = "time", "user", "administrator"
CAUSES = ("priority", "resources", "dependency", "held", "schedule", "limit", "budget", "request", "partition", "nodes", "starting")
CODES: Tuple[Tuple[str, str, str, str], ...] = (  # (pattern of the whole code, cause, who can clear it, meaning); the first match counts
    ("Priority", "priority", TIME, "Jobs with a higher priority come first in its partition."),
    ("Resources|Licenses|Constraints", "resources", TIME, "What it asks for is in use now; it starts when enough of it is free."),
    ("Dependency", "dependency", TIME, "It waits for another job that it depends on."),
    ("DependencyNeverSatisfied", "dependency", USER, "The job it depends on ended in a way that rules it out; it can never start."),
    ("JobHeldUser", "held", USER, "Its owner or an account coordinator holds it, until released."),
    ("JobHeldAdmin|JobHoldMaxRequeue", "held", ADMIN, "An administrator, or too many restarts, holds it."),
    ("BeginTime|Reservation", "schedule", TIME, "It waits for its start time or its reservation."),
    ("JobArrayTaskLimit", "limit", TIME, "Its array already runs as many tasks at once as the array allows."),
    (r"(?:QOS|Assoc)(?:Max|Min)\w*Per(?:Job|Node)(?:Limit)?|QOSMin\w+", "request", USER, "One job may not ask for this much, or this little; it cannot start unchanged."),
    (r"Partition(?:Node|Time|Cpu)Limit|PartitionConfig|MaxMemPerLimit", "request", USER, "It asks for more than its partition allows; it cannot start unchanged."),
    (
        r"BadConstraints|Invalid(?:Account|QOS)|AccountNotAllowed|QOSNotAllowed|ReservationDeleted|DeadLine",
        "request",
        USER,
        "Something it asks for is not valid here; it cannot start unchanged.",
    ),
    (r"(?:QOS|Assoc)Grp\w*(?<!Run)Minutes(?:Limit)?|QOSUsageThreshold", "budget", ADMIN, "Its account or QOS has used up a budget over time."),
    (
        r"(?:QOS|Assoc)(?:Grp|Max)\w+|Max\w+PerAccount|(?:QOS|Association)(?:Job|Resource|Time)Limit|AccountingPolicy",
        "limit",
        TIME,
        "Its user, account or QOS already uses as much as it may; it starts when some of those jobs end.",
    ),
    ("PartitionDown|PartitionInactive", "partition", ADMIN, "Its partition starts no jobs now."),
    ("ReqNodeNotAvail|NodeDown", "nodes", ADMIN, "Nodes that it needs are down, drained or reserved."),
    (r"Prolog|Cleaning|BurstBuffer(?:Resources|StageIn)|FedJobLock|SchedDefer|WaitingForScheduling", "starting", TIME, "Slurm is still preparing or considering it."),
)


def explain(reason: str) -> Optional[Dict[str, str]]:
    """Return the cause of a wait, who can clear it, and its meaning; None if the code is unknown."""
    if re.match("Nodes[ _]required", reason):  # squeue may write a sentence: "Nodes required for job are DOWN, DRAINED or reserved ..."
        reason = "ReqNodeNotAvail"
    code = re.match(r"[A-Za-z]+", reason)  # the code may be followed by more: "ReqNodeNotAvail, UnavailableNodes:n1"
    for pattern, cause, who, meaning in CODES:
        if code and re.fullmatch(pattern, code.group()):
            return OrderedDict([("cause", cause), ("cleared_by", who), ("meaning", meaning)])
    return None
