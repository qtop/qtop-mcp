# qtop-mcp

A read-only [MCP](https://modelcontextprotocol.io) server and command line over what
[qtop](https://github.com/qtop/qtop) knows about an HPC cluster. The server is
`qtop_mcp_server.py`, which uses only qtop's documented functions; what belongs here and what comes next is in [PROMPT.md](PROMPT.md).

```sh
qtop-mcp serve -- -b slurm -A                          # for an MCP client, names masked
qtop-mcp call list_nodes tier=free limit=5 -- -b slurm # one answer, as the client gets it
qtop-mcp doctor -- -b slurm                            # check qtop, one collection and every tool
qtop-mcp tools                                         # tools and their schemas
qtop-mcp config -- -b slurm -A                         # entry for a client's configuration (--client, --ssh)
```

Arguments after `--` go to qtop, 0.9.20261222 or newer; with both in one environment,
`qtop mcp ...` does the same. `qtop mcp --mcp-path /path/to/qtop_mcp.py ...` runs a checkout instead.

| Exit status | Kind of error | Try again? |
|---|---|---|
| 0 | none | |
| 2 | `invalid_argument`, or wrong usage | no |
| 3 | `not_found`: no such job in the current state | later |
| 4 | `collection_failed`: the scheduler or qtop did | later |
| 5 | `timeout`: raise `--timeout` | later |
| 6 | `unreadable`: a saved file that cannot give the answer | no |
| 7 | `internal`: a mistake of this server, explained in its log | no |

A client finds the same kind at the start of the error's text, and in `_meta` under `qtop/error`.

Everything reported is the scheduler's own account, not an independent measurement.
Masked names keep their meaning between calls of one server from qtop 0.9.20261222 on;
each `qtop-mcp call` numbers them afresh.

It speaks protocol version 2026-07-28, which has no handshake, and 2025-11-25 to 2024-11-05 with one.

`--input DIR` answers from the newest `qtop_state_*.json.gz` in a directory and runs no scheduler command.
`--me`, or `--user NAME`, shows that user's jobs in full; everybody else's become `other-1`, `other-2`, ...
of the user `(other)`, while totals stay those of the whole cluster. The
reasons that administrators give for a node's state are left out, as they may name people. [SITES.md](SITES.md) shows administrators how to serve agents from
recorded files, over SSH.

Every tool publishes an `outputSchema`, and every result says how old it is (`staleness_seconds`,
null if unknown) and where it comes from (`source`). `diagnostics` appears when qtop could not read
or match something, with its counts; `complete` says whether every record was read, or null where qtop cannot tell: before
0.9.20261227, and for schedulers other than Slurm. `capabilities` counts the records that carry
submit times, reasons and accelerators, so that "unknown" is not mistaken for "none".

`list_jobs min_wait=3600` lists the jobs that have waited an hour. Jobs and nodes carry the reason
and its time where the scheduler gives them; the user guide of qtop says which do.

While a job waits, `job_status` says what Slurm's reason means and who can clear it: `time` alone, its
`user`, who has to change the job, or an `administrator`.

`find_capacity accelerators=2 accelerator_type=a100 cpus=16` names the nodes where such a task fits now, the
tightest fit first, and the most that is free on one node. It goes by allocation only: qtop sees no memory,
limits or reservations of jobs, and those already waiting may come first. A node whose GPU use is unknown is
left out if accelerators are asked for, and counted in the note.

`finished_jobs` (prototype) tells what became of finished Slurm jobs: what ended them, exit status, CPU
efficiency and peak memory. The server never runs `sacct`. Let a cron job save the output of this command, and name
the file with `--finished FILE`:

```bash
TZ=UTC SLURM_TIME_FORMAT=standard sacct --allusers --duplicates --parsable2 --noconvert -S now-7days -E now -o JobID,User,Partition,State,ExitCode,Submit,Start,End,ElapsedRaw,TimelimitRaw,AllocCPUS,TotalCPU,MaxRSS,AllocTRES
```

It was written from Slurm's documentation and tried on made-up output only: compare its first answers with
`sacct` yourself.

`list_anomalies` lists what does not fit in the scheduler's own account: unavailable nodes and the jobs
still on them, resources given out beyond what a node has, one GPU given to two jobs, and jobs on nodes
that the job list lacks. Some sites oversubscribe on purpose, and an empty list proves no health.

PBS/Torque and SGE nodes also report their own load, a second opinion that the scheduler does not make up
(needs a qtop newer than `0.9.20261226`). `list_anomalies` then finds CPUs that jobs hold idle
(`idle_allocation`: load below a tenth of them) and nodes busy without any job (`load_without_jobs`: load
of 2 or more). A job that just began or waits for its input looks idle too, so ask before acting.
`load_reported_at: null` means that the scheduler gives no time for the load, which may then be old.

## Audit recorded states

```sh
qtop-mcp serve --audit-dir /var/lib/qtop-audit -- -b slurm                      # offers audit_report as well
qtop-mcp call audit_report --audit-dir /var/lib/qtop-audit --sacct sacct.txt    # one report
```

`audit_report` gives the report of `python -m qtop_py.audit` over the states that `qtop -w` or
`qtop --record` saved: device-hours per user, the gaps, the files it could not read and, with `--sacct`, where
Slurm's accounting disagrees. Arguments such as `max_gap=900` go before the options. The directory and the `sacct` file are fixed when the server starts; no
tool argument can name a file. Users appear as `user1`, `user2`, ... unless you add `--audit-users`; job
IDs, node names and file paths are shown, so `--audit-dir` refuses to run together with `-A`.
Agreement with `sacct` is no independent proof: both repeat what Slurm's controller said.

## Score the audit

```sh
qtop -b slurm -E -O && python benchmark.py qtop_json_*.json
```

`benchmark.py` puts one known fault at a time into recorded Slurm states or into accounting made to agree
with them, and counts what the audit finds. Over the 20 Slurm samples of qtop it finds all 503 faults it
could see, without a false alarm, and none of the 120 marked `BLIND`: more CPUs than allocated,
and whatever the scheduler and its accounting get wrong together. Only telemetry or a
measurement inside the job can show the last kind. `MAYBE` another GPU model: qtop after `0.9.20261227` finds it
where the state names the model.

Tests: `python -m pytest`, with `PYTHONPATH` set to a qtop checkout for those that read its samples.
`conformance/cases.json` holds requests and answers as plain JSON; `QTOP_MCP_COMMAND` names another
implementation to run them against. Not published on PyPI.
