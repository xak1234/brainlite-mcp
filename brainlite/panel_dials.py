"""Owner panel dials and the live request feed: green good, orange worth a look, red a problem, grey off."""
from __future__ import annotations

import math
import re
from collections.abc import Iterable
from datetime import datetime
from html import escape
from typing import Any

from .metrics import metric_text, usage_records

STAMP = re.compile(r"(?:[A-Z][a-z]{2} )?\d{4}-(\d\d)-(\d\d)[ T](\d\d:\d\d)(?::\d\d(?:\.\d+)?)?(?:\+00:00| UTC)?")
MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
CORE = {"brainlite.service": "API", "brainlite-worker.service": "Worker", "brainlite-panel.service": "Panel"}
OWN = re.compile(r"brainlite(?:-worker|-panel)?\.service|brainlite-(?:doctor|backup|metrics|push)\.(?:service|timer)"
                 r"|brainlite-(?:panel|usage)-journal(?:@\.service|\.socket)")
SCHEDULES = {"doctor": ("Doctor", 86400), "backup": ("Backup", 86400), "metrics": ("Metrics", 900),
             "push": ("Push", 900)}
WORD = {"ok": "good", "warning": "check", "failed": "problem", "off": "off"}
STYLE = """
.dials { --ok: #1f9d62; --check: #e8890c; --bad: #d64235; --off: var(--gap) }
@media (prefers-color-scheme: dark) { .dials { --ok: #4fd08b; --check: #f5a53a; --bad: #ff6b5e } }
.dial-row { display: grid; grid-template-columns: repeat(auto-fill, minmax(8.6rem, 1fr)); gap: .4rem .8rem }
.dial { display: flex; flex-direction: column; align-items: center; gap: .1rem; text-align: center; min-width: 0 }
.dial svg { width: 5.6rem; height: 5.6rem; display: block }
.dial circle { fill: none; stroke-width: 7; stroke-linecap: round } .dial .seg { stroke-linecap: butt }
.dial .track { stroke: var(--line) }
.dial .arc.ok { stroke: var(--ok) } .dial .arc.warning { stroke: var(--check) } .dial .arc.failed { stroke: var(--bad) } .dial .arc.off { stroke: var(--off) }
.dial.ok svg { filter: drop-shadow(0 0 .25rem color-mix(in srgb, var(--ok) 35%, transparent)) }
.dial.failed svg { filter: drop-shadow(0 0 .3rem color-mix(in srgb, var(--bad) 45%, transparent)) }
.dial text { text-anchor: middle; fill: var(--ink); font-family: system-ui, sans-serif; font-variant-numeric: tabular-nums }
.dial .big { font-size: 15px; font-weight: 750 } .dial .small { font-size: 8.5px; fill: var(--muted) }
.dial figcaption { display: flex; flex-direction: column; font-size: .72rem; line-height: 1.25; color: var(--muted) }
.dial figcaption b { color: var(--ink); font-size: .84rem }
.dial.warning figcaption b { color: var(--check) } .dial.failed figcaption b { color: var(--bad) }
.terminal { background: #07110c; border-color: #123522 } .terminal > h3 { color: #5fbf86 }
@media (min-width: 60rem) { .cards > .terminal { grid-column: span 2 } }
.terminal pre { margin: 0; height: 15.5rem; overflow: hidden; display: flex; flex-direction: column; justify-content: flex-end;
  font: .8rem/1.1rem ui-monospace, "Cascadia Mono", Consolas, monospace; color: #39ff88; text-shadow: 0 0 .35rem rgb(57 255 136 / 45%);
  white-space: pre; background: repeating-linear-gradient(transparent 0 1.1rem, rgb(57 255 136 / 3%) 1.1rem 2.2rem) }
.terminal .l { display: block; animation: line-in .35s calc(var(--i) * 70ms) both }
.terminal .dim { color: #1f9c55; text-shadow: none }
.terminal b { color: #ff6b5e; text-shadow: 0 0 .35rem rgb(255 107 94 / 50%) }
.terminal .cursor { animation: blink 1s steps(1) infinite }
@keyframes line-in { from { opacity: 0; transform: translateY(.6rem) } }
@keyframes blink { 50% { opacity: 0 } }
@media (prefers-reduced-motion: reduce) { .terminal .l, .terminal .cursor { animation: none } }
"""

def esc(value: object) -> str:
    return escape("—" if value is None or value == "" else str(value), quote=True)

def when(text: object) -> str:
    """Short UTC form of a systemd or ISO timestamp; anything else unchanged."""
    m = STAMP.fullmatch(str(text))
    return f"{int(m[2])} {MONTHS[int(m[1]) - 1]} {m[3]}" if m else str(text)

def unit_problem(unit: dict[str, str]) -> int:
    """0 good, 1 check, 2 problem. Units that are not part of brainlite (left by one-off runs) count as a check at most."""
    state = unit.get("ActiveState", "unknown")
    if not OWN.fullmatch(unit["Id"]):
        return int(state == "failed" or unit.get("Result") not in (None, "", "success"))
    if state == "failed" or unit.get("Result") not in (None, "", "success"):
        return 2
    return int(state == "unknown" or (unit["Id"] in CORE and state != "active"))

def _epoch(text: object) -> float | None:
    m = re.search(r"(\d{4}-\d\d-\d\d)[ T](\d\d:\d\d:\d\d)", str(text or ""))
    return datetime.fromisoformat(f"{m[1]}T{m[2]}+00:00").timestamp() if m else None

def _span(seconds: float) -> str:
    s = int(max(0, seconds))
    for size, unit, small, sub in ((86400, "d", 3600, "h"), (3600, "h", 60, "m"), (60, "m", 1, "s")):
        if s >= size:
            return f"{s // size}{unit} {s % size // small}{sub}"
    return f"{s}s"

def ring(tone: str, fraction: float, big: object, small: str = "", sweep: int = 360, segments: Iterable[str] = ()) -> str:
    """An SVG dial: a full ring, a 270-degree gauge, or a ring of coloured segments (one per check)."""
    length = 2 * math.pi * 30
    arc, start, segs = length * sweep / 360, -90 if sweep == 360 else 135, list(segments)
    parts = [f'<circle r="30" class="track" stroke-dasharray="{arc:.1f} {length:.1f}" transform="rotate({start})"/>']
    parts += [f'<circle r="30" class="arc seg {seg}" stroke-dasharray="{arc / len(segs) - 3:.1f} {length:.1f}" '
              f'transform="rotate({start + i * sweep / len(segs):.1f})"/>' for i, seg in enumerate(segs)]
    if not segs:
        parts.append(f'<circle r="30" class="arc {tone}" stroke-dasharray="{arc * max(0.0, min(1.0, fraction)):.1f} {length:.1f}" '
                     f'transform="rotate({start})"/>')
    parts.append(f'<text y="{-1 if small else 6}" class="big">{esc(big)}</text>' + (f'<text y="14" class="small">{esc(small)}</text>' if small else ""))
    return f'<svg viewBox="-40 -40 80 80" aria-hidden="true">{"".join(parts)}</svg>'

def dial(label: str, tone: str, svg: str, caption: str, hover: str = "") -> str:
    tip = f' title="{esc(hover)}"' if hover else ""
    return (f'<figure class="dial {tone}"{tip}>{svg}<figcaption><b>{esc(label)}</b>'
            f'<span class="sr">{WORD[tone]}: </span><span>{esc(caption)}</span></figcaption></figure>')

def dial_card(title: str, dials: Iterable[str], link: str = "") -> str:
    return f'<article class="reading wide dials"><h3>{esc(title)}</h3>{link}<div class="dial-row">{"".join(dials)}</div></article>'

def service_dial(unit: dict[str, str], label: str, now: float) -> str:
    state = unit.get("ActiveState", "unknown")
    tone = "ok" if state == "active" else "warning" if state in ("activating", "reloading", "deactivating") else "failed"
    since = _epoch(unit.get("StateChangeTimestamp"))
    up = _span(now - since) if since else ""
    hover = f'{unit["Id"]} · {state} ({unit.get("SubState") or "—"}) since {unit.get("StateChangeTimestamp") or "—"}'
    if state == "active":
        return dial(label, tone, ring(tone, 1, "Up", up), f"up {up}", hover)
    return dial(label, tone, ring(tone, 1, state.title()[:7]), f"{state} {up}".strip(), hover)

def schedule_dial(timer: dict[str, str], service: dict[str, str], label: str, period: int, now: float) -> str:
    """The arc fills as the next run approaches; the colour is the last run's outcome."""
    following = _epoch(timer.get("NextElapseUSecRealtime"))
    if timer.get("ActiveState") != "active" or not following:
        return dial(label, "off", ring("off", 0, "Off"), "not scheduled")
    failed = service.get("ActiveState") == "failed" or service.get("Result") not in (None, "", "success")
    tone = "failed" if failed else "ok" if service.get("StateChangeTimestamp") not in (None, "", "n/a") else "warning"
    last = {"ok": "last run ok", "failed": "last run failed"}.get(tone, "no run yet")
    left = following - now
    return dial(label, tone, ring(tone, 1 - left / period, _span(left).split()[0], "next"),
                f"{last} · next {when(timer.get('NextElapseUSecRealtime'))}",
                f'{timer["Id"]} · last run {service.get("StateChangeTimestamp") or "never"} · {service.get("Result") or "—"}')

def status_dials(units: list[dict[str, str]], now: float, link: str) -> str:
    by_id = {u["Id"]: u for u in units}
    dials = [service_dial(by_id.get(uid, {"Id": uid}), label, now) for uid, label in CORE.items()]
    dials += [schedule_dial(by_id[f"brainlite-{key}.timer"], by_id.get(f"brainlite-{key}.service", {}), label, period, now)
              for key, (label, period) in SCHEDULES.items() if f"brainlite-{key}.timer" in by_id]
    return dial_card("Services and schedules", dials, link)

def health_dials(report: dict[str, Any] | None, latest: dict[str, Any], floor_gb: int, health: dict[str, Any],
                 queue: list[dict[str, Any]], backup: dict[str, Any] | None, now: float) -> str:
    """Thresholds are the ones doctor, the disk floor and the search target already use."""
    dials = []
    if report:
        marks = [{"ok": "ok", "warn": "warning"}.get(c["status"], "failed") for c in report["checks"]]
        tone = "failed" if "failed" in marks else "warning" if "warning" in marks else "ok"
        dials.append(dial("Doctor", tone, ring(tone, 1, f'{marks.count("ok")}/{len(marks)}', "checks", segments=marks),
                          f'{report["status"]} · {when(report["at"])}'))
    else:
        dials.append(dial("Doctor", "warning", ring("warning", 0, "?"), "no completed report"))
    free, total, floor = latest.get("disk_free"), latest.get("disk_total"), floor_gb * 1024**3
    if free is not None and total:
        tone = "failed" if free < floor else "warning" if free < 2 * floor else "ok"
        number, unit = metric_text(free, "bytes").split()
        dials.append(dial("Free disk", tone, ring(tone, free / total, number, unit, 270),
                          f'of {metric_text(total, "bytes")} · floor {floor_gb} GiB'))
    if backup is not None:
        age = (now - backup["modified"]) / 3600 if backup.get("modified") else None
        tone = "failed" if age is None or age > 50 else "warning" if age > 26 or not backup.get("restore_checked") else "ok"
        dials.append(dial("Backup", tone, ring(tone, 1 - (age or 99) / 52, "none" if age is None else f"{age:.0f}h", "" if age is None else "old", 270),
                          ("restore checked" if backup.get("restore_checked") else "not restore-checked") + f' · {metric_text(backup.get("newest_bytes"), "bytes")}'))
    missing, cover = health.get("missing_embeddings"), health.get("embed_coverage")
    if cover is not None:
        tone = "warning" if missing else "ok"
        dials.append(dial("Embeddings", tone, ring(tone, cover, f"{cover * 100:.0f}%", "covered", 270), f"{missing or 0} chunks waiting"))
    ai = str(health.get("ai_endpoint", "unknown"))
    tone = {"up": "ok", "down": "failed"}.get(ai, "warning")
    dials.append(dial("AI endpoint", tone, ring(tone, 1, ai.title()), "local embedding server"))
    failed = (health.get("jobs") or {}).get("failed_7d") or 0
    waiting = sum(r["total"] for r in queue if r["status"] in ("queued", "running"))
    oldest = max((r["oldest_seconds"] or 0 for r in queue if r["status"] == "queued"), default=0)
    tone = "failed" if failed else "warning" if oldest > 3600 else "ok"
    dials.append(dial("Job queue", tone, ring(tone, 1, waiting, "waiting"), f"{failed} failed in 7 days" + (f" · oldest {_span(oldest)}" if oldest else "")))
    p95, calls = latest.get("p95_ms.search"), latest.get("calls.search")
    tone = "ok" if p95 is None or p95 < 400 else "warning" if p95 < 1000 else "failed"
    dials.append(dial("Search speed", tone, ring(tone, (p95 or 0) / 1000, "idle" if p95 is None else f"{p95:.0f}", "" if p95 is None else "ms p95", 270),
                      f"{calls or 0} searches in 15 min · under 400 ms is green"))
    return dial_card("Health at a glance", dials)

async def live_feed() -> str:
    """The newest API calls as a green terminal. Only time, tool, duration and outcome ever reach the panel."""
    try:
        records: list[tuple[str, str, float, bool]] | None = await usage_records()
    except (OSError, ValueError, TypeError, TimeoutError):
        records = None
    if records is None:
        lines = ['<span class="dim">usage journal unavailable</span>']
        head = "Live requests"
    else:
        lines = [f'<span class="l" style="--i:{i}"><span class="dim">{esc(ts[11:19])}</span> {"ok " if ok else "<b>ERR</b>"} '
                 f'{esc(f"{tool:<22}")} {ms:>8.1f} ms</span>'
                 for i, (ts, tool, ms, ok) in enumerate(records[-14:])] or ['<span class="dim">no calls in the last 17 minutes</span>']
        head = f"Live requests · {len(records)} calls in 17 min · {sum(not r[3] for r in records)} failed · refreshes every 15 s"
    return (f'<article class="reading terminal"><h3>{esc(head)}</h3><pre aria-live="off">'
            + "\n".join(lines) + '\n<span class="cursor">▋</span></pre></article>')
