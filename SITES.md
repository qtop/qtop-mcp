# For administrators: a read-only view for AI agents

Agents that ask "what is free?" or "why does my job wait?" tend to run `squeue` in a loop. qtop-mcp can
answer from files instead: one cron job asks the scheduler, and any number of agents read the result.

## 1. Record the state every few minutes

As an account that may see every job, from cron on a host with the scheduler's commands:

```sh
qtop -b slurm --all -O --record -o savepath=/var/lib/qtop-mcp -o auto_delete_old_output_files_after=24h
```

Give the files their own directory, as qtop deletes old ones there. They hold every user's name and jobs,
and only the recording account can read them.

## 2. Choose who may read what

| Your site | Setup | Keeps users apart? |
|---|---|---|
| everybody may see all jobs in `squeue` | let users read the files (`chmod a+r` after each recording), and each runs `qtop-mcp serve --input /var/lib/qtop-mcp --me` | no: `--me` only tidies the view, as users can open the files |
| users may see only their own jobs | keep the files closed; the recording account serves them over SSH with a fixed command per key | yes |

For the second, one line per user in that account's `~/.ssh/authorized_keys`:

```text
restrict,command="qtop-mcp serve --input /var/lib/qtop-mcp --user alice" ssh-ed25519 AAAA... alice
```

`restrict` allows no terminal and no forwarding, and SSH runs this command whatever the client asks for.
Everybody else's jobs then appear as `other-1`, `other-2`, ... of the user `(other)`. Reasons of drained nodes are
shown as administrators wrote them. A user alone on a queue can still be guessed from its totals.

## 3. What users put in their client

```sh
qtop-mcp config --ssh qtop@login.example.org --input /var/lib/qtop-mcp       # Claude Code, VS Code, Gemini CLI: mcpServers
qtop-mcp config --client codex --ssh qtop@login.example.org ...              # ~/.codex/config.toml
qtop-mcp config --client opencode --ssh qtop@login.example.org ...           # opencode.jsonc
```

The agent can then run on the user's own computer, and needs neither a shell nor an agent on the login node.
`ssh` must work without a password prompt; the entry sets `BatchMode`, so it fails at once otherwise.

## What it costs, and what it cannot do

- One small process per connected client, no daemon and no open port. It reads the newest file again
  after `--cache-ttl` seconds (default 30), and only when asked.
- With `--input` it starts no command. Without it, each server runs the scheduler's commands at most once per `--cache-ttl`.
- It offers no tool that submits, changes or cancels anything, or that reads a file named by the agent.
- Every answer says when the state was collected (`collected_at`, `staleness_seconds`). If cron stops, the age
  grows; nothing else warns, so watch the age of the newest file.
- An agent with a shell on the cluster can still run `squeue`: this replaces that need, it does not forbid it.

Check a setup with `qtop-mcp doctor --input /var/lib/qtop-mcp --user alice`; it also asks the
scheduler's commands for their version. Not tried at a real site yet:
please report what differs.
