"""Export a consistent rollback bundle from brainlite's committed records."""
from __future__ import annotations

import os
import tempfile
from datetime import datetime
from pathlib import Path

import psycopg

from .config import SOURCE_RE
from .markdown import normalize_slug


def export_since(dsn: str, since: datetime, out: Path) -> dict[str, int]:
    if since.utcoffset() is None:
        raise ValueError("Supply a timestamp with a UTC offset.")
    if out.is_symlink() or (out.exists() and (not out.is_dir() or any(out.iterdir()))):
        raise ValueError("Choose a new or empty export directory.")
    out.parent.mkdir(parents=True, exist_ok=True)
    counts = dict(pages=0, deleted=0, facts=0, timeline=0, manifest=0)
    with tempfile.TemporaryDirectory(dir=out.parent, prefix=".brainlite-export-") as tmp:
        # Rename the completed subdirectory. Cleanup also works after a failed query or file write.
        bundle = Path(tmp) / "bundle"
        bundle.mkdir(mode=0o700)
        with psycopg.connect(dsn) as db:
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            db.execute("SET LOCAL TIME ZONE 'UTC'")
            with db.cursor(name="export_pages") as cur, (bundle / "deleted.txt").open("x", encoding="utf-8") as deleted:
                cur.execute("""SELECT source_id,slug,content,deleted_at FROM pages
                    WHERE updated_at > %s OR deleted_at > %s ORDER BY source_id, slug""", (since, since))
                for source, slug, content, tombstone in cur:
                    if not SOURCE_RE.fullmatch(source) or slug != normalize_slug(slug):
                        raise ValueError("Unsafe stored page path.")
                    if tombstone is not None:
                        deleted.write(f"{source}:{slug}\n")
                        counts["deleted"] += 1
                    else:
                        path = bundle / source / (slug + ".md")
                        path.parent.mkdir(parents=True, exist_ok=True)
                        with path.open("xb") as stream:
                            stream.write(content.encode("utf-8"))
                        counts["pages"] += 1
            queries = {
                "facts": """SELECT to_jsonb(f)::text FROM facts f WHERE created_at > %s AND legacy IS NULL
                             ORDER BY created_at,id""",
                "timeline": """SELECT (to_jsonb(t) || jsonb_build_object('source_id',p.source_id,'slug',p.slug))::text
                             FROM timeline_entries t JOIN pages p ON p.id=t.page_id
                             WHERE t.created_at > %s AND t.legacy IS NULL ORDER BY t.created_at,t.id""",
                "manifest": """SELECT jsonb_build_object('time',created_at,'op',op,'source',source_id,
                             'slug',slug,'revision',revision)::text FROM writes WHERE created_at > %s
                             ORDER BY created_at,request_id""",
            }
            for name, query in queries.items():
                with db.cursor(name="export_" + name) as rows, (bundle / f"{name}.jsonl").open("x", encoding="utf-8") as dest:
                    rows.execute(query, (since,))
                    for (line,) in rows:
                        dest.write(line + "\n")
                        counts[name] += 1
        os.rename(bundle, out)
    return counts
