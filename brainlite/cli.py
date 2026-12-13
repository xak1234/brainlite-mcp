"""The local brainlite CLI. Output data goes to stdout and diagnostics to stderr."""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
import traceback
from datetime import datetime
from pathlib import Path
from typing import Any

import psycopg

from . import credentials
from .config import load_config
from .setup import migrate


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="brainlite")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("init", "migrate", "doctor"):
        commands.add_parser(name)
    export = commands.add_parser("export-since", help="export a rollback snapshot from brainlite")
    export.add_argument("since", type=datetime.fromisoformat, help="ISO 8601 timestamp with UTC offset")
    export.add_argument("--out", type=Path, required=True, help="new or empty output directory")
    panel = commands.add_parser("panel", help="serve the owner panel or record a history sample")
    panel.add_subparsers(dest="action").add_parser("sample", help="append one local metrics sample")
    bench = commands.add_parser("bench")
    bench.add_argument("--retrieval", action="store_true",
                       help="replay the fixed retrieval set against its recorded baseline (run as brainlite)")
    bench.add_argument("--set", dest="retrieval_set", type=Path)
    backup = commands.add_parser("backup")
    backup.add_argument("--prune", type=int, metavar="KEEP", help="keep the newest KEEP backups")
    reindex = commands.add_parser("reindex")
    reindex.add_argument("--embed-missing", action="store_true", required=True,
                         help="queue a scan for live pages with missing chunk vectors")
    repair = commands.add_parser("repair").add_subparsers(dest="action", required=True)
    repair_files = repair.add_parser("files")
    repair_files.add_argument("--verify-all", action="store_true")
    commands.add_parser("git").add_subparsers(dest="action", required=True).add_parser("commit-now")
    jobs = commands.add_parser("jobs").add_subparsers(dest="action", required=True)
    jobs.add_parser("list").add_argument("--failed", required=True, action="store_true")
    retry = jobs.add_parser("retry").add_mutually_exclusive_group(required=True)
    retry.add_argument("--failed", action="store_true", help="retry all eligible failed jobs")
    retry.add_argument("--id", type=int, metavar="ID", help="retry a single failed job")
    credentials.add_commands(commands)
    search = commands.add_parser("search")
    search.add_argument("query")
    search.add_argument("--match", choices=("keyword", "hybrid"), default="hybrid")
    search.add_argument("--source", "--source-id", dest="source_id")
    search.add_argument("--sources", "--source-ids", dest="source_ids", nargs="+")
    search.add_argument("--types", nargs="+")
    search.add_argument("--limit", type=int, default=20)
    search.add_argument("--offset", type=int, default=0)
    search.add_argument("--snippet-chars", type=int, default=300)
    search.add_argument("--return-unit", choices=("page", "chunk"), default="page")
    search.add_argument("--token-budget", type=int)
    return parser.parse_args()


async def run_search(config: dict[str, Any], args: argparse.Namespace) -> int:
    from .search import PermissionDenied, Search

    values = vars(args).copy()
    values.pop("command")
    search = Search(config)
    try:
        async with await psycopg.AsyncConnection.connect(config["db"]["dsn"], autocommit=True) as db:
            rows, note = await search.search(db, **values)
    except PermissionDenied as exc:
        print(exc.code, file=sys.stderr)
        return 1
    finally:
        await search.aclose()
    print(json.dumps(rows, ensure_ascii=False, default=str))
    if note:
        print(note, file=sys.stderr)
    return 0


def run(args: argparse.Namespace) -> int:
    config = load_config()
    dsn = config["db"]["dsn"]
    if args.command == "export-since":
        from .export import export_since

        try:
            counts = export_since(dsn, args.since, args.out)
        except ValueError as exc:
            print(str(exc), file=sys.stderr)
            return 2
        print(json.dumps(counts))
        return 0
    if args.command == "panel":
        if args.action == "sample":
            from .metrics import append_sample, collect

            append_sample(config, asyncio.run(collect(config)))
            return 0
        from .panel import serve

        serve(config)
        return 0
    if args.command in ("token", "client", "auth"):
        return credentials.run(args, config)
    if args.command == "doctor":
        from .operations_cli import doctor

        return asyncio.run(doctor(config))
    if args.command == "backup":
        from .operations_cli import backup

        return backup(config, args.prune)
    if args.command == "bench" and getattr(args, "retrieval", False):
        from .retrieval import run_retrieval

        return asyncio.run(run_retrieval(config, args.retrieval_set))
    if args.command == "bench":
        from .bench import run_bench

        return run_bench(config)
    if args.command == "reindex":
        from .embedding_jobs import start_reindex

        if config["server"]["mode"] != "live":
            print("A missing-vector scan requires live mode.", file=sys.stderr)
            return 1
        asyncio.run(start_reindex(config))
        print("Missing-vector scan queued.")
        return 0
    if args.command == "repair":
        from .worker import repair

        count = asyncio.run(repair(config, verify_all=args.verify_all))
        print(f"Repaired {count} files.")
        return 0
    if args.command == "git":
        if config["server"]["mode"] != "live":
            print("Mirror mode is read-only and has no pending Git changes.", file=sys.stderr)
            return 1
        from .git_jobs import commit_live_repos

        commits = asyncio.run(commit_live_repos(config))
        print(f"Committed pending changes in {commits} repositories.")
        return 0
    if args.command == "jobs" and args.action == "retry":
        from .operations_cli import retry_failed_jobs

        if config["server"]["mode"] != "live":
            print("Job retries require live mode.", file=sys.stderr)
            return 1
        if args.id is not None and not 0 < args.id <= 2**63 - 1:
            print("Enter a positive job ID.", file=sys.stderr)
            return 1
        with psycopg.connect(dsn, autocommit=True) as db:
            count, remaining = retry_failed_jobs(db, args.id)
        print(f"Queued {count} failed jobs. {remaining} remain failed.")
        return int(bool(remaining) or (args.id is not None and count == 0))
    if args.command == "jobs":
        # Match the 200-row MCP list_jobs limit and keep private exception text out of the terminal.
        with psycopg.connect(dsn) as db:
            records = db.execute("""
                SELECT id,type,attempts,finished_at FROM jobs WHERE status='failed'
                ORDER BY finished_at DESC NULLS LAST,id DESC LIMIT 200
            """).fetchall()
        print(json.dumps([dict(zip(("id","type","attempts","finished_at"), row, strict=True))
                          for row in records], default=str))
        return 0
    if args.command == "init":
        print(f"Initialized sources and repositories. Schema version {migrate(config)}.")
    elif args.command == "migrate":
        print(f"Schema version {migrate(config)}.")
    elif args.command == "search":
        return asyncio.run(run_search(config, args))
    return 0


def main() -> int:
    args = arguments()
    try:
        return run(args)
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        # Database exceptions may contain private row details, URLs or bindings.
        # Report class and SQLSTATE only.
        state = getattr(exc, "sqlstate", None)
        detail = f" (SQLSTATE {state})" if state else ""
        frames = traceback.extract_tb(exc.__traceback__)
        context = " > ".join(f"{Path(f.filename).name}:{f.lineno}:{f.name}" for f in frames
                             if Path(__file__).parent in Path(f.filename).parents)
        print(f"brainlite {args.command} failed: {type(exc).__name__}{detail} at {context}", file=sys.stderr)
        return 1
