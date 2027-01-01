"""qtop-mcp: serve, list and call qtop's read-only MCP tools, also as "qtop mcp"."""

import argparse
import getpass
import json
import logging
import os
import re
import shlex
import subprocess  # argv list of this interpreter running qtop, never a shell
import sys
import time
from typing import Any, Callable, Dict, List, Optional, Sequence

import qtop_mcp_server as mcp

EXIT_USAGE = 2
CACHE_TTL, TIMEOUT = 30.0, 120.0  # seconds
ME = ""  # --me; the name is looked up where the server runs


def _seconds(text: str) -> float:
    value = float(text)
    if not 0 <= value <= 86400:  # false for nan as well
        raise argparse.ArgumentTypeError("expected 0 to 86400 seconds")
    return value


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="qtop-mcp", description=__doc__, epilog="Arguments after -- go to qtop, e.g. -- -b slurm -A")
    verbs = parser.add_subparsers(dest="verb", metavar="COMMAND")
    verbs.required = True
    collection = argparse.ArgumentParser(add_help=False)
    collection.add_argument("--input", metavar="PATH", help="never run a scheduler command: read this qtop -E export, recorded state, or the newest one in this directory")
    collection.add_argument("--cache-ttl", type=_seconds, default=CACHE_TTL, metavar="SECS", help="reuse a collected state this long (default 30)")
    collection.add_argument("--timeout", type=_seconds, default=TIMEOUT, metavar="SECS", help="time limit of the scheduler's commands (default 120); qtop gets 10 seconds more")
    one_user = collection.add_mutually_exclusive_group()
    one_user.add_argument("--user", metavar="NAME", help="show only this user's jobs in full; hide the names and job IDs of all others")
    one_user.add_argument("--me", action="store_const", dest="user", const=ME, help="the same for the account that runs the server")
    collection.add_argument("--audit-dir", metavar="DIR", help="offer audit_report over the states qtop -w or --record saved in DIR")
    collection.add_argument("--finished", metavar="FILE", help="offer finished_jobs (prototype) over this saved output of the sacct command in README.md")
    collection.add_argument("--sacct", metavar="FILE", help="let audit_report compare them with this saved sacct output")
    collection.add_argument("--audit-users", action="store_true", help="let audit_report name the users (default: user1, user2, ...)")
    verbs.add_parser("serve", parents=[collection], help="read-only MCP server over stdin and stdout")
    verbs.add_parser("tools", help="print the tools with their input and output schemas as JSON")
    call = verbs.add_parser("call", parents=[collection], help="call one tool and print the exact MCP result")
    call.add_argument("tool", choices=sorted(mcp.TOOLS))
    call.add_argument("arguments", nargs="*", metavar="NAME=VALUE")
    verbs.add_parser("doctor", parents=[collection], help="check qtop, one collection and every tool, with their times")
    config = verbs.add_parser("config", parents=[collection], help="print the entry for an MCP client that starts serve with the same options")
    config.add_argument("--client", choices=sorted(CLIENTS), default="json", help="codex, opencode, or json for the others (default)")
    config.add_argument("--ssh", metavar="HOST", help="let the client reach the server on HOST through ssh; paths and --me then mean those of HOST")
    return parser


def _codex(command: List[str]) -> str:
    return "[mcp_servers.qtop]\ncommand = %s\nargs = %s" % (json.dumps(command[0]), json.dumps(command[1:]))  # a TOML string is written as in JSON


CLIENTS: Dict[str, Callable[[List[str]], str]] = {
    "codex": _codex,  # ~/.codex/config.toml
    "json": lambda command: json.dumps({"mcpServers": {"qtop": {"type": "stdio", "command": command[0], "args": command[1:]}}}, indent=1),
    "opencode": lambda command: json.dumps({"mcp": {"servers": {"qtop": {"type": "local", "command": command}}}}, indent=1),
}


def _server_command(args: argparse.Namespace, qtop_args: Sequence[str]) -> List[str]:
    """Return the command that starts serve with the options given to config; a client starts it from anywhere, so paths are absolute."""
    command = ["qtop-mcp", "serve"]
    for name, path in (("--input", args.input), ("--audit-dir", args.audit_dir), ("--sacct", args.sacct), ("--finished", args.finished)):
        command += [name, path if args.ssh else os.path.abspath(path)] if path else []
    for name, value, default in (("--cache-ttl", args.cache_ttl, CACHE_TTL), ("--timeout", args.timeout, TIMEOUT)):
        command += [name, "%g" % value] if value != default else []
    command += ["--audit-users"] if args.audit_users else []
    command += [] if args.user is None else ["--me"] if args.user == ME else ["--user", args.user]
    command += ["--"] + list(qtop_args) if qtop_args else []
    return ["ssh", "-T", "-o", "BatchMode=yes", args.ssh, " ".join(shlex.quote(part) for part in command)] if args.ssh else command


def _arguments(tool: str, pairs: Sequence[str]) -> Dict[str, Any]:
    """Turn NAME=VALUE into tool arguments; the server checks them against the tool's schema."""
    values: Dict[str, Any] = {}
    for pair in pairs:
        name, equals, value = pair.partition("=")
        if not equals:
            raise ValueError("expected NAME=VALUE, not %r" % pair)
        is_integer = mcp.TOOLS[tool][1].get(name, {}).get("type") == "integer"
        values[name] = int(value) if is_integer else value
    return values


def doctor(server: mcp.Server) -> int:
    """Print qtop's support report, then try each tool that needs no argument; return the first failure's exit status."""
    support = subprocess.run([sys.executable, "-m", "qtop_py.qtop", "--support-info"], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, universal_newlines=True, check=False)
    print(support.stdout.strip() or "qtop --support-info failed with exit status %d" % support.returncode)
    status = 0
    for name in (entry["name"] for entry in mcp.tool_definitions(server.without) if not entry["inputSchema"]["required"]):
        if status and name not in mcp.OPTIONS:
            continue  # the others read the same state: do not ask a failing scheduler again
        started = time.time()
        result = server.call_tool({"name": name})
        size = len(result["content"][0]["text"])
        print("%-16s %s in %.1f s" % (name, result["content"][0]["text"] if result["isError"] else "ok, %d characters," % size, time.time() - started))
        status = status or _exit_status(result)
    return status


def _exit_status(result: Dict[str, Any]) -> int:
    return mcp.KINDS[result["_meta"][mcp.ERROR_KEY]["kind"]][0] if result["isError"] else 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Run one command and return its exit status: 0, 2 for wrong usage, or that of the tool error's kind."""
    argv = list(sys.argv[1:] if argv is None else argv)
    split = argv.index("--") if "--" in argv else len(argv)
    qtop_args: List[str] = argv[split + 1 :]
    parser = _parser()
    args = parser.parse_args(argv[:split])
    logging.basicConfig(stream=sys.stderr, level=logging.WARNING)  # stdout carries only results
    if args.verb == "tools":
        print(json.dumps(mcp.tool_definitions(), indent=1))
        return 0
    if args.input and not re.fullmatch(r"(?:(?:-A|--anonymize|-b \S+|--batch-system[ =]\S+)(?: |$))*", " ".join(qtop_args)):
        parser.error("with --input, only -A and -b SCHEDULER can follow --: nothing is collected")
    if (args.sacct or args.audit_users) and not args.audit_dir:
        parser.error("--sacct and --audit-users need --audit-dir")
    masked = any(re.match(r"-[A-Za-z]*A|--an", arg) for arg in qtop_args)  # also -GA and --anon
    if (args.user is not None) + masked + bool(args.audit_dir) > 1:
        parser.error("use one of -A, --user (or --me) and --audit-dir: each shows names that another one hides")
    if args.finished and masked:
        parser.error("--finished would show the names that -A masks; use one of them")
    if args.verb == "config":
        if args.ssh and args.ssh.startswith("-"):
            parser.error("--ssh needs a host, not an option of ssh")
        print(CLIENTS[args.client](_server_command(args, qtop_args)))
        return 0
    user = getpass.getuser() if args.user == ME else args.user
    source = mcp.StateSource(qtop_args, args.input, args.cache_ttl, args.timeout, user)
    jobs = mcp.FinishedSource(args.finished, user) if args.finished else None
    server = mcp.Server(source, mcp.AuditSource(args.audit_dir, args.sacct, args.audit_users) if args.audit_dir else None, jobs)
    if args.verb == "serve":
        server.serve(sys.stdin.buffer, sys.stdout.buffer)
        return 0
    if args.verb == "doctor":
        return doctor(server)
    try:
        arguments = _arguments(args.tool, args.arguments)
    except ValueError as error:
        sys.stderr.write("qtop-mcp call: %s\n" % error)
        return EXIT_USAGE
    result = server.call_tool({"name": args.tool, "arguments": arguments})
    print(json.dumps(result, indent=1))
    return _exit_status(result)


if __name__ == "__main__":
    sys.exit(main())
