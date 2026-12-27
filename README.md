# qtop-mcp

A read-only [MCP](https://modelcontextprotocol.io) server and command line over what
[qtop](https://github.com/qtop/qtop) knows about an HPC cluster. It imports the server from
qtop; what belongs here and what comes next is in [PROMPT.md](PROMPT.md).

```sh
qtop-mcp serve -- -b slurm -A                          # for an MCP client, names masked
qtop-mcp call list_nodes tier=free limit=5 -- -b slurm # one answer, as the client gets it
qtop-mcp tools                                         # tools and their input schemas
qtop-mcp config -- -b slurm -A                         # entry for a client's configuration
```

Arguments after `--` go to qtop. With qtop 0.9.20261222 or newer in the same environment,
`qtop mcp ...` does the same. Exit status: 0, 1 for a tool error, 2 for wrong usage.

Everything reported is the scheduler's own account, not an independent measurement.
Masked names keep their meaning between calls of one server from qtop 0.9.20261222 on;
each `qtop-mcp call` numbers them afresh.

Tests: `python -m pytest`. Not published on PyPI.
