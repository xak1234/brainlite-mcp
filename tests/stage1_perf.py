"""Run the DESIGN §13 search workload in-process against the stage 1 import."""

from __future__ import annotations

import asyncio
import json
import math
import socket
import statistics
import sys
import time
import tomllib
from collections import Counter
from pathlib import Path
from typing import Any

import httpx2
import psycopg

from brainlite.search import Search

FIXED_QUERIES = Path(__file__).with_name("queries.txt")
WARMUPS = 50
TITLE_QUERIES = 200


class CountingTransport(httpx2.AsyncHTTPTransport):
    """Count actual embedding requests, optionally directing them to a closed port."""

    def __init__(self, closed_port: int | None = None) -> None:
        super().__init__(trust_env=False, retries=0)
        self.closed_port = closed_port
        self.header_times: list[float] = []
        self.failures = 0

    async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
        if str(request.url) != "http://127.0.0.1:19010/v1/embeddings":
            raise ValueError("Unexpected request from search")
        if self.closed_port is not None:
            request.url = request.url.copy_with(port=self.closed_port)
        start = time.perf_counter()
        try:
            response = await super().handle_async_request(request)
        except (httpx2.RequestError, asyncio.CancelledError):
            self.failures += 1
            raise
        finally:
            self.header_times.append(1000 * (time.perf_counter() - start))
        if not response.is_success:
            self.failures += 1
        return response


async def select_queries(conn: psycopg.AsyncConnection[Any]) -> tuple[list[str], list[str]]:
    """Sample reproducibly. Keep private titles in memory and out of reports."""
    fixed = FIXED_QUERIES.read_text(encoding="utf-8").splitlines()
    if len(set(fixed)) != 20 or any(not query.strip() for query in fixed):
        raise ValueError("Expected exactly 20 distinct fixed queries")
    cursor = await conn.execute(
        """SELECT title FROM pages WHERE deleted_at IS NULL
           ORDER BY md5(source_id || '/' || slug || '/stage1'), id LIMIT 4096"""
    )
    seen = {query.casefold() for query in fixed}
    titles: list[str] = []
    for (title,) in await cursor.fetchall():
        words = title.split(maxsplit=6)
        if len(words) < 3:
            continue
        query = " ".join(words[: 3 + (len(titles) % 4)])
        if len(query) > 1000 or query.casefold() in seen:
            continue
        seen.add(query.casefold())
        titles.append(query)
        if len(titles) == WARMUPS + TITLE_QUERIES:
            return titles[:WARMUPS], titles[WARMUPS:] + fixed
    raise ValueError("Too few distinct 3–6 word queries in the import")


def p95(values: list[float]) -> float:
    return sorted(values)[math.ceil(0.95 * len(values)) - 1]


async def measure(
    config: dict[str, Any],
    conn: psycopg.AsyncConnection[Any],
    warmups: list[str],
    queries: list[str],
    mode: str,
    closed_port: int | None = None,
) -> dict[str, Any]:
    transport = CountingTransport(closed_port)
    search = Search(config, transport=transport)
    match = "keyword" if mode == "keyword" else "hybrid"
    samples: list[float] = []
    allowed = tuple(config["sources"]["ids"])
    observed: Counter[str] = Counter()
    errors: Counter[str] = Counter()
    warmup_errors: Counter[str] = Counter()
    rows_found = 0
    try:
        for query in warmups:
            try:
                await search.search(conn, query, match=match, source_id="__all__", read_sources=allowed)
            except Exception as exc:
                warmup_errors[type(exc).__name__] += 1
        calls_at_start = len(transport.header_times)
        failures_at_start = transport.failures
        for query in queries:
            start = time.perf_counter()
            try:
                rows, note = await search.search(
                    conn, query, match=match, source_id="__all__", read_sources=allowed
                )
            except Exception as exc:
                errors[type(exc).__name__] += 1
                continue
            finally:
                samples.append(1000 * (time.perf_counter() - start))
            has_fallback_note = bool(note and "keyword-only" in note)
            reported = {row["mode"] for row in rows}
            if not reported:
                reported.add("keyword-only" if has_fallback_note else match)
            observed_mode = reported.pop() if len(reported) == 1 else "mixed"
            if has_fallback_note != (observed_mode == "keyword-only"):
                observed_mode = "inconsistent"
            observed[observed_mode] += 1
            rows_found += bool(rows)
    finally:
        await search.aclose()
    header_times = transport.header_times[calls_at_start:]
    calls = len(header_times)
    total_calls = len(transport.header_times)
    limit = 400 if mode == "hybrid" else 150
    calls_ok = {
        "hybrid": calls == len(queries) and not transport.failures,
        "keyword": total_calls == 0,
        "keyword-only": total_calls > 0 and transport.failures == total_calls,
    }[mode]
    correct = observed[mode]
    latency_p95 = p95(samples)
    return {
        "mode": mode,
        "queries": len(samples),
        "with_hits": rows_found,
        "modes": dict(observed),
        "search_errors": dict(errors),
        "warmup_search_errors": dict(warmup_errors),
        "warmup_embedding_errors": failures_at_start,
        "timed_embedding_errors": transport.failures - failures_at_start,
        "timed_embedding_headers_p95_ms": round(p95(header_times), 2) if calls else None,
        "timed_embedding_headers_max_ms": round(max(header_times), 2) if calls else None,
        "correct_mode": correct,
        "warmup_requests": len(warmups),
        "warmup_embedding_calls": calls_at_start,
        "timed_embedding_calls": calls,
        "p50_ms": round(statistics.median(samples), 2),
        "p95_ms": round(latency_p95, 2),
        "max_ms": round(max(samples), 2),
        "target_p95_ms_below": limit,
        "pass": latency_p95 < limit and correct == len(samples) and calls_ok and not warmup_errors,
    }


async def main() -> int:
    with Path("/etc/brainlite.toml").open("rb") as stream:
        config = tomllib.load(stream)
    async with await psycopg.AsyncConnection.connect(config["db"]["dsn"], autocommit=True) as conn:
        await conn.execute("SET default_transaction_read_only = on")
        names = [f"chunks_emb_{source}" for source in config["sources"]["ids"]]
        cursor = await conn.execute(
            """SELECT c.relname, pg_prewarm(c.oid)
               FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
               WHERE n.nspname = 'public' AND c.relkind = 'i' AND c.relname = ANY(%s)
               ORDER BY c.relname""",
            (names,),
        )
        warmed: dict[str, int] = dict(await cursor.fetchall())
        if set(names) != set(warmed) or not all(warmed.values()):
            raise ValueError("Missing or empty vector index")
        print(f"Prewarmed {len(warmed)} HNSW indexes, {sum(warmed.values())} blocks.", flush=True)
        warmups, queries = await select_queries(conn)
        print("Stage 1 in-process search, all sources, warm database, unique queries.", flush=True)
        passed = True
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as closed:
            # Bound but never listening: connect() receives an actual refusal.
            closed.bind(("127.0.0.1", 0))
            for mode in ("hybrid", "keyword", "keyword-only"):
                port = closed.getsockname()[1] if mode == "keyword-only" else None
                result = await measure(config, conn, warmups, queries, mode, port)
                print(json.dumps(result, sort_keys=True), flush=True)
                passed = passed and result["pass"]
    return 0 if passed else 1


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main()))
    except Exception as exc:
        # Database/HTTP exception messages can carry parameters or query text.
        print(f"Stage 1 search check failed ({type(exc).__name__})", file=sys.stderr)
        sys.exit(2)
