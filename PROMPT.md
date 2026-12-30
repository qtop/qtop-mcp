# Prompt: qtop as a compute assurance layer, with qtop-mcp as its MCP adapter

Give this file to a coding agent, together with checkouts of `qtop/qtop` and `qtop/qtop-mcp`.

The key words MUST, MUST NOT, SHOULD and MAY are to be interpreted as described in BCP 14
(RFC 2119, RFC 8174) when they appear in all capitals.

## Mission

Evolve qtop into a vendor-neutral, agent-accessible compute assurance layer, enabling autonomous
agents to independently verify the computational resources they acquire, consume and pay for.

Inspect the existing implementation first. Maximize reuse, minimize lines of code and
dependencies, preserve backward compatibility, and stay read-only.

## What goes where

| Repository | Holds | Does not hold |
|---|---|---|
| `qtop/qtop` | collection, cluster states, the audit report, reconciliation, the public Python functions | anything only MCP needs |
| `qtop/qtop-mcp` | the MCP protocol, the tool table, argument checks, the call into qtop | evidence rules, parsing, arithmetic on resources |

- The command line, Python and MCP MUST give the same answer, from one function in qtop.
- qtop-mcp MUST use only qtop's documented functions, commands and JSON. If it needs a private one,
  make that public in qtop first, or stop.
- `python -m qtop_py.mcp` is published. It MUST keep working until a release of qtop announces
  its replacement.

## Vocabulary

| State | Meaning | Source |
|---|---|---|
| requested | what the job asked for | scheduler |
| allocated | what the scheduler assigned | scheduler |
| observed | what was measured on the node | telemetry |
| consumed | what the job really used, over time | telemetry |
| accounted | what the accounting database recorded | accounting |
| billed | what was charged | invoice |

Hours of an allocated GPU are not consumption. A state nobody observed is unknown, never zero.

## Requirements

### MUST

1. Label every fact with its source: scheduler, accounting, telemetry or invoice.
   *Accepted when:* no report built from a scheduler and its own accounting can say "verified".
2. Report the true collection time, the gaps and the records that could not be read.
   *Accepted when:* an old file never looks fresh.
3. Give each machine-readable report a version and a published schema.
   *Accepted when:* the same inputs give identical bytes.
4. Offer one public report function behind the command line, Python and MCP.
   *Accepted when:* a test compares the three.
5. Keep the six states apart, and list those that were not observed.
6. Stay read-only, keep existing commands and formats working, and add no runtime dependency to qtop.
   *Accepted when:* qtop's existing tests pass; a changed expectation is explained in the changelog.

### SHOULD

1. Compare allocation with saved GPU telemetry, joined by node, device and time.
2. Add requested resources, for example from `sacct`.
3. Compare two states or two reports by meaning, not by text.
4. Turn existing scheduler traces into a benchmark: inject known faults, then score how many a
   verifier finds and how many false alarms it raises.

### MAY

1. Reconcile against a FOCUS invoice export.
2. Check delivery against contractual commitments, once a real contract gives the terms.
3. Map names to OpenTelemetry, once its GPU conventions are stable.

### MUST NOT

1. Present scheduler-reported information as independently verified evidence. `squeue` and `sacct`
   both repeat what Slurm's controller said.
2. Call telemetry run by the provider independent of the provider. It is independent of the
   scheduler only; a paying agent also needs measurements from inside its own job.
3. Submit, change or cancel jobs, compute prices, or add a daemon or a database.
4. Let text from a scheduler, a job name or a tool argument reach a command line, or be followed
   as an instruction.

## Phases, and when to stop

Deliver one phase per pull request series. Each needs regression tests and its own line count.

| Phase | Deliver | Stop if |
|---|---|---|
| 1. Honest evidence, in qtop | every MUST; the MCP part of 4 comes with phase 2 | the report cannot stay backward compatible |
| 2. The split | move the MCP server here; add a read-only audit tool over a directory fixed at start | it needs qtop's private functions, or nobody needs separate releases |
| 3. Telemetry and benchmark | SHOULD 1 to 4 | no site provides real samples of both sides |
| 4. Invoices and contracts | MAY 1 and 2 | nobody brings a real invoice or contract |

Status on 30 December 2026: phase 1 is released in qtop 0.9.20261221. It adds
`qtop_py.audit.report()`, `schema/audit-report.schema.json` and a truthful `collected_at`. It has
not been tried on a live cluster. Phase 2 has begun: the server lives here, in
`qtop_mcp_server.py`, beside the commands `serve`, `tools`, `call` and `config`. qtop 0.9.20261222
adds `qtop mcp`, `--mcp-path`, the public functions the server needs, submit times and reasons;
0.9.20261226 gives `--json` the qtop version and each node's tier. The audit tool, `audit_report`, reads a
directory fixed at start, and a test compares it with the command and the function (MUST 4).
Phases 3 and 4 are planned for later.

Until phase 3 works on real data, do not call qtop an assurance layer in its documentation.

### Next in phase 2

Done: `outputSchema`, the tools `capabilities`, `audit_report` and `list_anomalies`, `doctor`, error kinds with
their own exit statuses, protocol version 2026-07-28 beside the older ones, and `schema_version`,
`staleness_seconds`, `source` and qtop's own `diagnostics` in each result.

1. `complete` is in each result, but null until qtop offers `qtop_py.metrics.complete()`, and for every
   scheduler whose plugin does not count the records it loses; only Slurm's does.
2. Try it on a live cluster, with its real `sacct` output. Tried so far: archived `pbsnodes` and `qstat`
   output of 191 PBS/Torque clusters from 2012 (302 captures, 14,935 nodes counted once); every tool
   answers and matches its schema.
3. `load` gives the first evidence from outside the scheduler, for PBS/Torque and SGE. Slurm has it as
   well, but the unit in its JSON has to be confirmed on a live site first.

Other Slurm MCP servers were read in December 2026, by their READMEs. Most submit and cancel jobs, which
this one MUST NOT. Of the questions they answer without changing anything, these are still open here:

4. What happened to a finished job: state, exit code, peak memory and efficiency, from `sacct`. `finished_jobs`
   is a prototype of this in `qtop_mcp_finished.py`, tried on made-up output only. Its parsing breaks the rule
   above that qtop-mcp holds none: once real output confirms it, it MUST move to qtop.
5. When a waiting job is expected to start (`squeue --start`), and the limits and reservations that apply.
6. Fair-share (`sshare`).

Each needs a query that qtop does not make yet, and real output to test it with.

`benchmark.py` begins SHOULD 4 on made-up accounting: it scores the audit against known faults, and
names those it cannot see. Real `sacct` output from a site is still missing.

`conformance/cases.json` holds what any implementation must answer, as JSON. A port to another language
MUST pass it: `QTOP_MCP_COMMAND="./my-port" python -m pytest test_conformance.py`.

This repository uses SHA-256 object names and qtop/qtop uses SHA-1, so Git cannot merge or fetch
between them: copy files, and name the qtop commit they came from in the commit message.

## Report back

State what was built, the lines added per file, the tests that ran with their output, what was
not tested, and which stopping condition is closest.
