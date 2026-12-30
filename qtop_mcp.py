"""qtop-mcp: serve, list and call qtop's read-only MCP tools, also as "qtop mcp"."""

import argparse
import json
import logging
import re
import sys
from typing import Any, Dict, List, Optional, Sequence

import qtop_mcp_server as mcp

EXIT_USAGE = 2


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="qtop-mcp", description=__doc__, epilog="Arguments after -- go to qtop, e.g. -- -b slurm -A")
    verbs = parser.add_subparsers(dest="verb", metavar="COMMAND")
    verbs.required = True
    collection = argparse.ArgumentParser(add_help=False)
    collection.add_argument("--input", metavar="FILE", help="read this qtop -E export or recorded state instead of running qtop")
    collection.add_argument("--cache-ttl", type=float, default=30.0, metavar="SECS", help="reuse a collected state this long (default 30)")
    collection.add_argument("--timeout", type=float, default=120.0, metavar="SECS", help="time limit of one qtop run (default 120)")
    collection.add_argument("--audit-dir", metavar="DIR", help="offer audit_report over the states qtop -w or --record saved in DIR")
    collection.add_argument("--sacct", metavar="FILE", help="let audit_report compare them with this saved sacct output")
    collection.add_argument("--audit-users", action="store_true", help="let audit_report name the users (default: user1, user2, ...)")
    verbs.add_parser("serve", parents=[collection], help="read-only MCP server over stdin and stdout")
    verbs.add_parser("tools", help="print the tools with their input and output schemas as JSON")
    call = verbs.add_parser("call", parents=[collection], help="call one tool and print the exact MCP result")
    call.add_argument("tool", choices=sorted(mcp.TOOLS))
    call.add_argument("arguments", nargs="*", metavar="NAME=VALUE")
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


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Run one command and return its exit status: 0, 1 for a tool error, 2 for wrong usage."""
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
    if args.input and qtop_args:
        parser.error("--input and qtop arguments are exclusive")
    if (args.sacct or args.audit_users) and not args.audit_dir:
        parser.error("--sacct and --audit-users need --audit-dir")
    source = mcp.StateSource(qtop_args, args.input, args.cache_ttl, args.timeout)
    if args.audit_dir and any(re.match(r"-[A-Za-z]*A|--an", arg) for arg in qtop_args):  # also -GA and --anon
        parser.error("--audit-dir would show the names that -A masks; use one of them")
    server = mcp.Server(source, mcp.AuditSource(args.audit_dir, args.sacct, args.audit_users) if args.audit_dir else None)
    if args.verb == "serve":
        server.serve(sys.stdin.buffer, sys.stdout.buffer)
        return 0
    try:
        arguments = _arguments(args.tool, args.arguments)
    except ValueError as error:
        sys.stderr.write("qtop-mcp call: %s\n" % error)
        return EXIT_USAGE
    result = server.call_tool({"name": args.tool, "arguments": arguments})
    print(json.dumps(result, indent=1))
    return int(result["isError"])


if __name__ == "__main__":
    sys.exit(main())
