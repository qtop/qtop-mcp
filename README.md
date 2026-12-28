# qtop-mcp

A read-only [MCP](https://modelcontextprotocol.io) server and command line over what
[qtop](https://github.com/qtop/qtop) knows about an HPC cluster. The server is
`qtop_mcp_server.py`, which uses only qtop's documented functions; what belongs here and what comes next is in [PROMPT.md](PROMPT.md).

```sh
qtop-mcp serve -- -b slurm -A                          # for an MCP client, names masked
qtop-mcp call list_nodes tier=free limit=5 -- -b slurm # one answer, as the client gets it
qtop-mcp tools                                         # tools and their schemas
qtop-mcp config -- -b slurm -A                         # entry for a client's configuration
```

Arguments after `--` go to qtop, 0.9.20261222 or newer; with both in one environment,
`qtop mcp ...` does the same. `qtop mcp --mcp-path /path/to/qtop_mcp.py ...` runs a checkout instead. Exit status: 0, 1 for a tool error, 2 for wrong usage.

Everything reported is the scheduler's own account, not an independent measurement.
Masked names keep their meaning between calls of one server from qtop 0.9.20261222 on;
each `qtop-mcp call` numbers them afresh.

Every tool publishes an `outputSchema`, and every result says how old it is (`staleness_seconds`,
null if unknown) and where it comes from (`source`). `capabilities` counts the records that carry
submit times, reasons and accelerators, so that "unknown" is not mistaken for "none".

`list_jobs min_wait=3600` lists the jobs that have waited an hour. Jobs and nodes carry the reason
and its time where the scheduler gives them; the user guide of qtop says which do.

Tests: `python -m pytest`, with `PYTHONPATH` set to a qtop checkout for those that read its samples. Not published on PyPI.
