"""qtop-mcp: serve, list and call qtop's read-only MCP tools, also as "qtop mcp"."""

import argparse
import getpass
import json
import logging
import re
import subprocess  # argv list of this interpreter running qtop, never a shell
import sys
import time
from typing import Any, Dict, List, Optional, Sequence

import qtop_mcp_server as mcp

EXIT_USAGE = 2
ME = ""  # --me; the name is looked up where the server runs


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="qtop-mcp", description=__doc__, epilog="Arguments after -- go to qtop, e.g. -- -b slurm -A")
    verbs = parser.add_subparsers(dest="verb", metavar="COMMAND")
    verbs.required = True
    collection = argparse.ArgumentParser(add_help=False)
    collection.add_argument("--input", metavar="PATH", help="never run a scheduler command: read this qtop -E export, recorded state, or the newest one in this directory")
    collection.add_argument("--cache-ttl", type=float, default=30.0, metavar="SECS", help="reuse a collected state this long (default 30)")
    collection.add_argument("--timeout", type=float, default=120.0, metavar="SECS", help="time limit of one qtop run (default 120)")
    one_user = collection.add_mutually_exclusive_group()
    one_user.add_argument("--user", metavar="NAME", help="show only this user's jobs in full; hide the names and job IDs of all others")
    one_user.add_argument("--me", action="store_const", dest="user", const=ME, help="the same for the account that runs the server")
    collection.add_argument("--audit-dir", metavar="DIR", help="offer audit_report over the states qtop -w or --record saved in DIR")
    collection.add_argument("--sacct", metavar="FILE", help="let audit_report compare them with this saved sacct output")
    collection.add_argument("--audit-users", action="store_true", help="let audit_report name the users (default: user1, user2, ...)")
    verbs.add_parser("serve", parents=[collection], help="read-only MCP server over stdin and stdout")
    verbs.add_parser("tools", help="print the tools with their input and output schemas as JSON")
    call = verbs.add_parser("call", parents=[collection], help="call one tool and print the exact MCP result")
    call.add_argument("tool", choices=sorted(mcp.TOOLS))
    call.add_argument("arguments", nargs="*", metavar="NAME=VALUE")
    verbs.add_parser("doctor", parents=[collection], help="check qtop, one collection and every tool, with their times")
    verbs.add_parser("config", help="print the mcpServers entry for an MCP client")
    return parser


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
    for name in (entry["name"] for entry in mcp.tool_definitions(server.audits is not None) if not entry["inputSchema"]["required"]):
        if status and name != mcp.AUDIT:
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
    if args.verb == "config":
        print(json.dumps({"mcpServers": {"qtop": {"command": "qtop-mcp", "args": ["serve", "--"] + qtop_args}}}, indent=1))
        return 0
    if args.input and not re.fullmatch(r"(?:(?:-A|--anonymize|-b \S+|--batch-system[ =]\S+)(?: |$))*", " ".join(qtop_args)):
        parser.error("with --input, only -A and -b SCHEDULER can follow --: nothing is collected")
    if (args.sacct or args.audit_users) and not args.audit_dir:
        parser.error("--sacct and --audit-users need --audit-dir")
    masked = any(re.match(r"-[A-Za-z]*A|--an", arg) for arg in qtop_args)  # also -GA and --anon
    if (args.user is not None) + masked + bool(args.audit_dir) > 1:
        parser.error("use one of -A, --user (or --me) and --audit-dir: each shows names that another one hides")
    user = getpass.getuser() if args.user == ME else args.user
    source = mcp.StateSource(qtop_args, args.input, args.cache_ttl, args.timeout, user)
    server = mcp.Server(source, mcp.AuditSource(args.audit_dir, args.sacct, args.audit_users) if args.audit_dir else None)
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
