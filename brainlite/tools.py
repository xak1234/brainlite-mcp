"""The public names and typed arguments in DESIGN section 9."""
from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from inspect import Parameter, Signature
from typing import Any

from mcp.server import MCPServer
from mcp.types import CallToolResult

SEARCH_ARGS = "query* limit offset match types snippet_chars return_unit token_budget"
READS = {
    "get_page": ("Read a page, content window, section or matching paragraphs.",
                 "slug* include_content content_only include_deleted include_timeline_entries body max_bytes cursor bytes section grep"),
    "list_pages": ("List pages from the allowed sources.", "limit offset sort slug_prefix type tag updated_after include_deleted"),
    "search": ("Search stored chunks and page names. All words must match; \"quoted phrases\" and uppercase OR work.", SEARCH_ARGS),
    "query": ("Run hybrid search on the allowed sources.", SEARCH_ARGS),
    "get_backlinks": ("List links from readable pages to this page.", "slug* limit offset type"),
    "get_links": ("List links to targets in the caller's sources.", "slug* limit offset link_type"),
    "traverse_graph": ("Return adjacent links in the requested direction.", "slug* direction depth"),
    "get_timeline": ("Read dated entries for a page.", "slug* after before since until limit"),
    "get_write_request": ("Look up a committed request and its effects.", "request_id*"),
    "recall": ("Recall stored facts with their provenance.", "entity question query grep since session_id limit include_expired budget_tokens"),
    "brief": ("Rebuild a subject's current state in one call: hub page, open items, recent pages and decisions. "
              "topic is a slug, a slug prefix such as projects/name, or words.", "topic* days limit"),
}
WRITES = {
    "put_page": ("Replace a page using the previously read revision.", "slug* content* expected_revision force request_id allow_empty"),
    "capture": ("Capture text as a new page or update the named page.", "content* slug type force expected_revision request_id"),
    "append_page": ("Append text once for the supplied request ID.", "slug* text* request_id* region separator expected_revision"),
    "add_timeline_entry": ("Add a dated entry to a page and its timeline.", "slug* date* summary* detail source request_id"),
    "delete_page": ("Soft delete a page with revision protection.", "slug* expected_revision force request_id"),
    "remember": ("Store facts with explicit provenance.", "fact items provenance entity kind valid_from ttl replaces request_id"),
    "retry_job": ("Requeue a failed job.", "id*"),
}
OPS = {
    "get_health": ("Return cached operational counts and status.", ""),
    "get_brain_health": ("Return the latest doctor summary.", ""),
    "get_brain_identity": ("Return this store's identity and capabilities.", ""),
    "whoami": ("Return the authenticated principal and grants.", ""),
    "run_doctor": ("Run the requested diagnostic checks.", "only"),
    "list_jobs": ("List accessible job records.", "status name limit finished_since"),
    "get_job_stats": ("Summarize job outcomes within a time window.", "since_hours"),
    "list_skills": ("Return the store's skill catalogue status.", ""),
    "request_tools": ("Report tool availability.", ""),
}
_TYPES: dict[str, Any] = {}
for _field in "include_content content_only include_deleted include_timeline_entries include_expired force allow_empty".split():
    _TYPES[_field] = bool
for _field in "max_bytes limit offset snippet_chars token_budget depth budget_tokens replaces id since_hours days".split():
    _TYPES[_field] = int
for _field in ("source_ids", "types", "only"):
    _TYPES[_field] = list[str]
_TYPES.update(bytes=dict[str, int], items=list[dict[str, Any]])


def wire_json(response: Any) -> Any:
    """The JSON-RPC message of an /mcp reply: one SSE event (DESIGN A18) or, for an HTTP error, a JSON body."""
    if response.headers.get("content-type", "").startswith("text/event-stream"):
        data = [line[5:].lstrip() for line in response.text.splitlines() if line.startswith("data:")]
        return json.loads(data[-1])
    return response.json()


def register(mcp: MCPServer[Any], dispatch: Callable[[str, dict[str, Any]], Awaitable[CallToolResult]]) -> None:
    def handler(name: str, fields: list[str]) -> Callable[..., Awaitable[CallToolResult]]:
        async def call(**values: Any) -> CallToolResult:
            return await dispatch(name, {k:v for k,v in values.items() if v is not None})

        parameters = []
        for field in fields:
            key = field.removesuffix("*")
            parameters.append(Parameter(key, Parameter.KEYWORD_ONLY, annotation=_TYPES.get(key, str),
                                        default=Parameter.empty if field.endswith("*") else None))
        call.__name__ = name
        setattr(call, "__signature__", Signature(parameters, return_annotation=CallToolResult))
        return call

    for name, (description, spec) in {**READS, **WRITES, **OPS}.items():
        fields = spec.split() + (["source_id"] if name in WRITES else ["source_id", "source_ids"])
        mcp.add_tool(handler(name, fields), name=name, description=description, structured_output=False)
