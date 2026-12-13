"""Loopback MCP contract replay against the isolated live-mode contract database."""
from __future__ import annotations

import hashlib
import json
import os
import secrets
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx2
import psycopg
import pytest

from brainlite.reports import write_report
from brainlite.tools import wire_json

FIXTURES = Path("/srv/brainlite/docs/fixtures")
REPORT = Path("/srv/brainlite/reports/stage2-http-contract.json")
DSN = "dbname=brainlite_s2test host=/var/run/postgresql"
URL = "http://127.0.0.1:13006/mcp"
TOOLS = set("""get_page list_pages search query get_backlinks get_links traverse_graph get_timeline
    get_write_request recall brief get_health get_brain_health get_brain_identity whoami run_doctor list_jobs
    get_job_stats list_skills request_tools put_page capture append_page add_timeline_entry delete_page
    remember retry_job""".split())
CASES = sorted(p.stem for p in FIXTURES.glob("*.json"))
BOUNDARY = """get_page list_pages search query get_backlinks get_links traverse_graph
              get_timeline recall get_write_request brief""".split()
ADDITIONAL = {
    "unrecorded_tool_contracts", "source_boundary_write_and_hidden_reads", "page_windows_sections_aliases_and_grep",
    "pagination_notice_and_literal_prefix", "authorized_cross_source_data_and_private_fact", "replies_are_one_sse_event",
}
ALERT = "qa/weather-station/wind-alert"
GRAPH = "qa/weather-station/overview"
TIMELINE = "qa/weather-station/maintenance"
RECORDED_ID = "84965580-ed71-4e29-b071-c5ef6557a033"
PAGE = "id:i slug:s source_id:s type:s title:s compiled_truth:s timeline:s frontmatter:o tags:a revision:s content_hash:s created_at:s updated_at:s deleted_at:s? readonly:b chars:i size:o"
LINK = "from_slug:s from_source_id:s to_slug:s to_source_id:s link_type:s context:s link_source:s origin_slug:n origin_source_id:n origin_field:n"
HIT = "slug:s source_id:s title:s type:s chunk_id:i heading:s chunk_text:s score:d matched:a mode:s updated_at:s truncated:b"
FACT = "id:i fact_id:s fact:s kind:s entity_slug:s? source_id:s valid_from:s valid_until:s? expired_at:s? superseded_by:i? source:s provenance:s source_session:s? source_page_slug:s? source_turn:s? source_quote:s? speaker:s? extractor_model:s? confidence:d created_at:s"
RECEIPT = "status:s noop:b slug:s source_id:s revision:s chunks:i links:i persistence:o embedding_state:s request_id:s"
ERROR = "error:s code:s message:s retryable:b"


def require(condition: bool, message: str) -> None:
    # Never include tokens, private contents, or whole MCP/fixture payloads in assertion failures.
    if not condition:
        raise AssertionError(message)


def compatible(left: Any, right: Any) -> bool:
    if type(left) in (int, float) and type(right) in (int, float):
        return True
    return type(left) is type(right)


def shape(value: Any, fields: str, recorded: Any = None) -> None:
    require(isinstance(value, dict), "Expected a JSON object")
    types = {"i": (int,), "d": (int,float), "s": (str,), "b": (bool,), "o": (dict,),
             "a": (list,), "n": (type(None),)}
    for item in fields.split():
        key, fmt = item.split(":")
        require(key in value, "Missing contract field " + key)
        actual = value[key]
        permitted = types[fmt.rstrip("?")] + ((type(None),) if fmt.endswith("?") else ())
        require(type(actual) in permitted, "Wrong JSON type for field " + key)
        if isinstance(recorded, dict) and recorded.get(key) is not None and actual is not None:
            require(compatible(actual, recorded[key]), "Fixture type differs for " + key)


class RPC:
    def __init__(self, token: str) -> None:
        self.http = httpx2.Client(timeout=30, trust_env=False, follow_redirects=False, headers={
            "Authorization":"Bearer "+token, "Accept":"application/json, text/event-stream",
            "MCP-Protocol-Version":"2025-06-18"})
        self.serial = 0

    def request(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        self.serial += 1
        response = self.http.post(URL, json={"jsonrpc":"2.0","id":self.serial,"method":method,"params":params})
        require(response.status_code == 200, f"MCP {method} HTTP {response.status_code}")
        reply = wire_json(response)
        require(reply.get("id")==self.serial and "result" in reply, "MCP request failed: "+method)
        return reply["result"]

    def call(self, tool: str, args: dict[str, Any], *, error: str | None = None) -> Any:
        reply = self.request("tools/call", {"name":tool,"arguments":args})
        require("structuredContent" not in reply, "Unexpected structured content")
        require(isinstance(reply.get("content"),list) and bool(reply["content"]), "Missing MCP content")
        for item in reply["content"]:
            require(item.get("type")=="text" and isinstance(item.get("text"),str), "Incorrect MCP envelope")
        raw = reply["content"][0]["text"]
        require("[quoted conversation excerpt" not in raw, "Legacy wrapper in "+tool)
        obj = json.loads(raw)
        if reply.get("isError"):
            shape(obj, ERROR)
            require(error is not None and obj["code"]==error and obj["error"]==error,
                    f"{tool} returned unexpected tool error {obj['code']}")
        else:
            require(error is None, "Expected tool failure: "+tool)
        return obj


class Sandbox:
    def __init__(self, db: Any) -> None:
        self.db = db
        self.run = uuid4().hex
        self.slug = "qa/stage2-contract-" + self.run
        self.clients: list[RPC] = []
        self.names: list[str] = []
        self.covered: list[str] = []
        self.boundary: list[str] = []
        self.additional: set[str] = set()

    def principal(self, write: str, reads: list[str]) -> RPC:
        token = "bl_" + secrets.token_urlsafe(32)
        digest = hashlib.sha256(token.encode()).hexdigest()
        name = "fixture-" + self.run + "-" + str(len(self.clients))
        self.db.execute("""INSERT INTO api_tokens(token_hash,name,scopes,write_source,read_sources)
            VALUES (%s,%s,ARRAY['read','write'],%s,%s)""", (digest,name,write,reads))
        client = RPC(token)
        self.clients.append(client)
        self.names.append(name)
        return client

    def prepare(self) -> None:
        self.all = self.principal("default", ["default","crypt","claude","chatgpt"])
        self.restricted = self.principal("default", ["default"])
        self.foreign = self.principal("chatgpt", ["default","chatgpt"])
        require(self.all.call("whoami", {})["mode"]=="live","Fixture server must be isolated live mode")
        for client, slug, content in [
            (self.all,ALERT,"# AMNOTIFY\n\nSkylark relay contract seed."),
            (self.all,GRAPH,"# Skylark relay\n\n[["+self.slug+"]]"),
            (self.all,TIMELINE,"# Fixture timeline"),
            (self.all,self.slug,"# Fixture anchor\n\nSkylark relay. [["+GRAPH+"]]"),
            (self.foreign,self.slug+"-foreign","# Unshared fixture\n\nSkylark relay. [[default:"+self.slug+"]]"),
        ]:
            client.call("put_page",{"slug":slug,"content":content,"force":True})
        self.restricted.call("put_page",{"slug":self.slug,"content":"# Fixture anchor\n\nSkylark relay. [["+
            GRAPH+"]] [[chatgpt:"+self.slug+"-foreign]]","force":True,"request_id":self.run+"-ok"})
        self.foreign.call("add_timeline_entry",{"slug":self.slug+"-foreign","date":"2026-11-23","summary":"foreign event"})
        self.all.call("add_timeline_entry",{"slug":TIMELINE,"date":"2026-11-23","summary":"Contract event"})
        self.restricted.call("add_timeline_entry",{"slug":self.slug,"date":"2026-11-23","summary":"Allowed event"})
        for client in (self.restricted,self.foreign):
            client.call("remember",{"fact":"Skylark relay fixture "+self.run,"provenance":"contract test",
                                    "entity":self.slug})
        self.foreign.call("put_page",{"slug":self.slug+"-receipt","content":"Foreign receipt",
                                      "request_id":self.run+"-hidden"})
        if not self.db.execute("SELECT 1 FROM writes WHERE request_id=%s",(RECORDED_ID,)).fetchone():
            self.all.call("put_page",{"slug":"qa/contract-recorded-receipt","content":"Fixed fixture request",
                                      "force":True,"request_id":RECORDED_ID})
        self.failed = self.db.execute("""INSERT INTO jobs(type,dedupe_key,payload,status,attempts,
            last_error,finished_at) VALUES ('git_commit',%s,'{"source_id":"default"}','failed',3,
            'contract fixture',now()) RETURNING id""",(self.run,)).fetchone()[0]

    def close(self) -> None:
        for client in self.clients:
            client.http.close()
        self.db.execute("DELETE FROM api_tokens WHERE name=ANY(%s)",(self.names,))


@pytest.fixture(scope="module")
def box() -> Iterator[Sandbox]:
    if os.getenv("BRAINLITE_STAGE2_CONTRACT") != "1":
        pytest.skip("Set BRAINLITE_STAGE2_CONTRACT=1 with the isolated :13006 fixture service running")
    with psycopg.connect(DSN, autocommit=True) as db:
        require(db.execute("SELECT current_database()").fetchone()==("brainlite_s2test",),"Wrong contract database")
        sandbox = Sandbox(db)
        try:
            sandbox.prepare()
            yield sandbox
        finally:
            sandbox.close()
            complete = (sorted(sandbox.covered)==CASES and sorted(sandbox.boundary)==sorted(BOUNDARY)
                        and sandbox.additional==ADDITIONAL)
            write_report(REPORT, dict(ok=complete,
                         fixtures_expected=len(CASES), fixtures_passed=sorted(sandbox.covered),
                         boundary_passed=sorted(sandbox.boundary), additional_passed=sorted(sandbox.additional),
                         live_port=13006))

def receipt(value: Any, extra: str, original: Any) -> None:
    shape(value, RECEIPT+" "+extra, original)
    shape(value["persistence"], "mode:s file_written:b git_state:s", original.get("persistence"))


def replay_write(b: Sandbox, case: str, record: dict[str, Any]) -> None:
    op, orig = record["operation"], record["outcome"]
    slug = b.slug + "-" + case
    if case == "write_put_page_conflict":
        b.all.call(op, {"slug": slug, "content":"Original"})
        err = b.all.call(op, {"slug":slug,"content":"Changed"}, error=record["error_code"])
        shape(err, ERROR+" current_revision:s")
    elif op == "put_page":
        receipt(b.all.call(op, {"slug":slug,"content":"A contract page"}), "", orig)
    elif op == "capture":
        receipt(b.all.call(op, {"slug":slug,"content":"A contract capture"}), "channel:s content_hash:s", orig)
    elif op == "append_page":
        b.all.call("put_page", {"slug":slug,"content":"Append target"})
        result = b.all.call(op, {"slug":slug,"text":"Appended line","request_id":uuid4().hex})
        receipt(result, "region:s appended_bytes:i body_bytes:i chunks_new:i", orig)
    elif op == "add_timeline_entry":
        b.all.call("put_page", {"slug":slug,"content":"Timeline target"})
        result = b.all.call(op, {"slug":slug,"date":"2026-11-23","summary":"A contract timeline"})
        receipt(result, "entry:o bullet:s", orig)
        shape(result["entry"], "date:s source:s summary:s", orig["entry"])
    elif op == "remember":
        result = b.all.call(op, {"fact":"An additional contract fact "+b.run,"provenance":"contract test"})
        shape(result, "id:s status:s entity_slug:s? valid_until:s? status_text:s persistence:o protocol_version:i", orig)
        shape(result["persistence"], "mode:s", orig["persistence"])
    else:
        raise AssertionError("No replay for write fixture "+case)


def recorded_value(record: dict[str, Any]) -> Any:
    if "decoded" in record:
        return record["decoded"][0]
    raw = record["response"]["result"]["content"][0]["text"]
    return json.loads(raw)


def rowlist(items: Any, fields: str, orig: Any, *, require_row: bool = True) -> None:
    require(isinstance(items, list) and (bool(items) or not require_row), "Expected populated fixture array")
    sample = orig[0] if isinstance(orig,list) and orig else None
    for row in items:
        shape(row, fields, sample)


def read_shape(tool: str, case: str, args: dict[str,Any], obj: Any, orig: Any) -> None:
    if tool == "get_page":
        if args.get("body") == "none":
            shape(obj, "slug:s source_id:s type:s revision:s title:s frontmatter:o tags:a chars:i size:o chunks:o", orig)
            require(not set(("compiled_truth","timeline","content")).intersection(obj), "body=none emitted page bytes")
            shape(obj["chunks"], "total:i embedded:i")
        else:
            shape(obj, PAGE + (" content:s" if args.get("include_content") else ""), orig)
            require(not set(("quoted","origin","trust_tier")).intersection(obj), "Legacy page keys")
        shape(obj["size"], "total_bytes:i total_lines:i")
    elif tool == "list_pages":
        rowlist(obj,"slug:s source_id:s type:s title:s updated_at:s updated_at_iso:s",orig)
        for row in obj:
            require(row["updated_at"].endswith("Z") and row["updated_at_iso"].endswith("Z"), "Non-UTC list timestamp")
    elif tool in {"search","query"}:
        rowlist(obj,HIT,orig)
    elif tool in {"get_links","get_backlinks","traverse_graph"}:
        extension = {"get_links":" resolved:b","traverse_graph":" depth:i","get_backlinks":""}[tool]
        rowlist(obj,LINK+extension,orig)
    elif tool == "get_timeline":
        rowlist(obj,"id:i page_id:i date:s source:s summary:s detail:s created_at:s",orig)
    elif tool == "get_write_request":
        shape(obj,"request_id:s state:s retry_after_ms:n revision:s outcome:o operation:s source_id:s slug:s "
                  "created_at:s updated_at:s effects:a",orig)
        rowlist(obj["effects"],"kind:s state:s",orig["effects"])
    elif tool == "recall":
        shape(obj,"facts:a total:i facts_order:s protocol_version:i results:a budget_tokens:i budget_used:d dropped_count:i",orig)
        rowlist(obj["facts"],FACT,orig["facts"])
        rowlist(obj["results"],HIT,orig["results"], require_row=False)
    elif tool == "get_health":
        shape(obj,"status:s page_count:i chunk_count:i embed_coverage:d missing_embeddings:i stale_pages:i "
                  "orphan_pages:i dead_links:i brain_score:i jobs:o ai_endpoint:s mode:s version:s computed_at:s",orig)
        shape(obj["jobs"],"queued:i running:i failed_7d:i")
    elif tool == "get_brain_health":
        shape(obj,"schema_version:i status:s checks:o",orig)
        require(all(v in ("ok","warn","fail") for v in obj["checks"].values()),"Unexpected health check status")
    elif tool == "get_brain_identity":
        shape(obj,"name:s version:s engine:s page_count:i chunk_count:i last_sync_iso:n update_available:b "
                  "latest_version:s capabilities:a",orig)
    elif tool == "whoami":
        shape(obj,"transport:s auth:s token_name:s client_id:s? scopes:a expires_at:s? write_source:s "
                  "read_sources:a mode:s version:s",orig)
    elif tool == "list_jobs":
        rowlist(obj,"id:i name:s status:s attempts:i created_at:s finished_at:s? last_error:s?",orig)
    elif tool == "get_job_stats":
        shape(obj,"schema_version:i window_hours:i by_status:o by_type:a queue_health:o no_worker:b wedged:b",orig)
        shape(obj["by_status"],"queued:i running:i done:i failed:i")
        shape(obj["queue_health"],"waiting:i active:i stalled:i",orig["queue_health"])
        rowlist(obj["by_type"],"name:s total:i completed:i failed:i",orig["by_type"])
    elif tool == "list_skills":
        shape(obj,"schema_version:i skills:a note:s",orig)
    elif tool == "run_doctor":
        shape(obj,"status:s checks:a")
        rowlist(obj["checks"],"name:s status:s message:s fix:s",None,require_row=False)
    else:
        raise AssertionError("No response schema for "+case)


@pytest.mark.parametrize("case", CASES)
def test_gbrain_fixture_replay(box: Sandbox, case: str) -> None:
    record = json.loads((FIXTURES/(case+".json")).read_text())
    if case.startswith("write_"):
        replay_write(box, case, record)
    else:
        name,args = record["tool"], record["arguments"]
        if name in ("-initialize", "-tools/list"):
            reply = box.all.request(name[1:],args)
            if name=="-initialize":
                shape(reply,"protocolVersion:s capabilities:o serverInfo:o instructions:s",record["response"]["result"])
                shape(reply["serverInfo"],"name:s version:s")
                require(reply["serverInfo"]["name"]=="brainlite", "Unexpected server name")
            else:
                rowlist(reply["tools"],"name:s inputSchema:o",record["response"]["result"]["tools"])
                require({row["name"] for row in reply["tools"]}==TOOLS,"Tools list differs from DESIGN")
        elif case in ("get_page_missing","get_write_request_unknown"):
            err = box.all.call(name,args,error="page_not_found" if case=="get_page_missing" else "not_found")
            shape(err, ERROR+(" suggestions:a" if case=="get_page_missing" else ""), recorded_value(record))
        elif case=="run_doctor":
            result = box.all.request("tools/call",{"name":name,"arguments":args})
            payload = json.loads(result["content"][0]["text"])
            if result.get("isError"):
                shape(payload,ERROR,recorded_value(record))
                require(payload["code"]=="invalid_params","Unexpected unknown doctor check error")
            else:
                read_shape(name,case,args,payload,None)
            valid = box.all.call(name,{"only":["db"]})
            read_shape(name,case,{},valid,None)
            require(any(r["name"]=="db" for r in valid["checks"]),"Missing known doctor check")
        else:
            # Replay the recorded options on the corresponding seeded, synthetic page.
            targets = {"get_page": ALERT, "get_links": GRAPH, "get_backlinks": GRAPH,
                       "traverse_graph": GRAPH, "get_timeline": TIMELINE}
            if name in targets:
                args = args | {"slug": targets[name]}
            read_shape(name,case,args,box.all.call(name,args),recorded_value(record))
    box.covered.append(case)


def test_unrecorded_tool_contracts(box: Sandbox) -> None:
    shape(box.all.call("request_tools",{}),"tools:a listed:b note:s")
    shape(box.all.call("retry_job",{"id":box.failed}),"id:i status:s")
    box.all.call("retry_job",{"id":box.failed},error="invalid_params")
    slug = box.slug + "-delete"
    created = box.all.call("put_page",{"slug":slug,"content":"Delete sample"})
    result = box.all.call("delete_page",{"slug":slug,"expected_revision":created["revision"]})
    receipt(result, "", {})
    require(result["status"]=="soft_deleted","Expected a soft delete receipt")
    box.additional.add("unrecorded_tool_contracts")


@pytest.mark.parametrize("name", BOUNDARY)
def test_source_boundary(box: Sandbox, name: str) -> None:
    all_args: dict[str,dict[str,Any]] = {
        "get_page":{"slug":box.slug}, "list_pages":{"limit":25},
        "search":{"query":"skylark","limit":25,"match":"keyword"},
        "query":{"query":"skylark","limit":25},
        "get_backlinks":{"slug":box.slug},"get_links":{"slug":box.slug},
        "traverse_graph":{"slug":box.slug},"get_timeline":{"slug":box.slug},
        "recall":{"query":"skylark","limit":25},"get_write_request":{"request_id":box.run+"-ok"},
        "brief":{"topic":"skylark","limit":20},
    }
    args = all_args[name]
    for select in ({}, {"source_id":"__all__"}):
        obj = box.restricted.call(name, args | select)
        if name in ("get_page","get_write_request"):
            require(obj["source_id"]=="default","Page/receipt escaped source grant")
        elif name in ("list_pages","search","query"):
            require(bool(obj) and all(x["source_id"]=="default" for x in obj),"Search/list escaped grant")
        elif name in ("get_backlinks","get_links","traverse_graph"):
            require(bool(obj) and all(x["from_source_id"]==x["to_source_id"]=="default" for x in obj),
                    "Graph exposed a restricted endpoint")
        elif name=="get_timeline":
            require(bool(obj) and all(x["summary"]!="foreign event" for x in obj),"Timeline escaped grant")
        elif name=="brief":
            rows = ([obj["hub"]] if obj["hub"] else []) + obj["recent"] + obj["decisions"] + obj["open"]
            require(bool(rows) and all(x["source_id"]=="default" for x in rows),"Brief escaped grant")
        elif name=="recall":
            require(bool(obj["facts"]) and all(x["source_id"]=="default" for x in obj["facts"]+obj["results"]),
                    "Recall escaped grant")
    box.restricted.call(name, args | {"source_id":"chatgpt"}, error="permission_denied")
    box.boundary.append(name)


def test_source_boundary_write_and_hidden_reads(box: Sandbox) -> None:
    box.restricted.call("put_page",{"slug":box.slug,"source_id":"crypt","content":"Denied"},error="permission_denied")
    box.restricted.call("get_page",{"slug":box.slug+"-foreign"},error="page_not_found")
    reply = box.restricted.request("tools/call",{"name":"get_write_request",
                  "arguments":{"request_id":box.run+"-hidden"}})
    error = json.loads(reply["content"][0]["text"])
    require(reply.get("isError") is True and error.get("code") in ("not_found","permission_denied"),
            "Foreign request ID exposed a receipt")
    require("outcome" not in error and "slug" not in error, "Foreign receipt metadata leaked")
    box.additional.add("source_boundary_write_and_hidden_reads")

def test_page_windows_sections_aliases_and_grep(box: Sandbox) -> None:
    slug, alias = box.slug+"-views", box.slug+"-alias"
    content = "---\naliases: ["+alias+"]\n---\n\n# Surface\n\n## First\n\nA βeta probe.\n\n## Second\n\nTail."
    box.all.call("put_page",{"slug":slug,"content":content})
    actual = box.restricted.call("get_page",{"slug":alias,"content_only":True})
    require(set(actual)=={"slug","revision","source_id","content"} and actual["content"]==content,
            "Alias/content_only projection mismatch")
    first = box.restricted.call("get_page",{"slug":slug,"max_bytes":20,"include_content":True})
    require(first.get("truncated") is True and first["next_cursor"],"Expected a continuation cursor")
    segments = [first["content"]]
    cursor = first["next_cursor"]
    for _ in range(32):
        part = box.restricted.call("get_page",{"slug":slug,"cursor":cursor,"max_bytes":20})
        shape(part,"slug:s source_id:s revision:s content:s next_cursor:s? size:o")
        segments.append(part["content"])
        cursor=part["next_cursor"]
        if cursor is None:
            break
    require("".join(segments)==content, "Cursor windows did not reconstruct the UTF-8 file")
    section = box.restricted.call("get_page",{"slug":slug,"section":"FIRST"})
    require(section["heading_path"] and "βeta" in section["content"] and "Second" not in section["content"],
            "Wrong section boundary")
    grep = box.restricted.call("get_page",{"slug":slug,"grep":"βETA"})
    require(grep["total_matches"]==1 and isinstance(grep["matches"][0]["line"],int),
            "Case-insensitive paragraph match failed")
    box.restricted.call("get_page",{"slug":slug,"section":"never a section"},error="not_found")
    box.additional.add("page_windows_sections_aliases_and_grep")


def test_pagination_notice_and_literal_prefix(box: Sandbox) -> None:
    slug = box.slug+"_%/page"
    box.all.call("put_page",{"slug":slug,"content":"Literal prefix"})
    box.all.call("put_page",{"slug":box.slug+"12/page","content":"Unrelated"})
    hits = box.restricted.call("list_pages",{"slug_prefix":box.slug+"_%/"})
    require([r["slug"] for r in hits]==[slug],"SQL wildcard in prefix was not treated literally")
    result = box.restricted.request("tools/call",{"name":"list_pages","arguments":{"limit":1}})
    require(any(text.get("text")=="[brainlite] truncated: next offset=1" for text in result["content"][1:]),
            "Missing page notice")
    box.additional.add("pagination_notice_and_literal_prefix")

def test_authorized_cross_source_data_and_private_fact(box: Sandbox) -> None:
    # Establish positive controls for the restricted graph, receipt and recall checks above.
    outgoing = box.all.call("get_links", {"slug":box.slug, "source_id":"default"})
    incoming = box.all.call("get_backlinks", {"slug":box.slug, "source_id":"default"})
    require(any(r["to_source_id"]=="chatgpt" for r in outgoing), "Missing cross-source link control")
    require(any(r["from_source_id"]=="chatgpt" for r in incoming), "Missing cross-source backlink control")
    receipt_row = box.all.call("get_write_request", {"request_id":box.run+"-hidden"})
    require(receipt_row["source_id"]=="chatgpt","Missing cross-source receipt control")
    text = "Skylark relay fixture "+box.run
    changed = box.db.execute("""UPDATE facts SET legacy=coalesce(legacy,'{}') || '{"visibility":"private"}'
        WHERE fact=%s AND source_id IN ('default','chatgpt')""", (text,)).rowcount
    require(changed==2,"Expected private fact controls in two test sources")
    selected = box.restricted.call("recall", {"grep":text, "source_id":"__all__"})
    require([r["source_id"] for r in selected["facts"]]==["default"], "Private fact did not follow the source grant")
    box.additional.add("authorized_cross_source_data_and_private_fact")


def test_replies_are_one_sse_event_like_gbrain(box: Sandbox) -> None:
    """DESIGN A18: clients that read only SSE data lines (HAL) must parse every reply."""
    for method, params in (("initialize", {"protocolVersion":"2025-06-18","capabilities":{},
                                           "clientInfo":{"name":"contract","version":"1"}}),
                           ("tools/call", {"name":"whoami","arguments":{}}),
                           ("tools/call", {"name":"get_page","arguments":{"slug":box.slug+"-missing"}})):
        response = box.all.http.post(URL, json={"jsonrpc":"2.0","id":7,"method":method,"params":params})
        require(response.status_code == 200, "MCP " + method + " HTTP " + str(response.status_code))
        require(response.headers.get("content-type","").startswith("text/event-stream"), "Reply is not SSE")
        data = [line for line in response.text.splitlines() if line.startswith("data:")]
        require(len(data) == 1 and json.loads(data[0][5:]).get("id") == 7, "Expected exactly one data line")
    only_json = box.all.http.post(URL, headers={"Accept":"application/json"},
                                  json={"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"whoami","arguments":{}}})
    require(only_json.status_code == 406, "A client that cannot read SSE must be refused, as GBrain does")
    box.additional.add("replies_are_one_sse_event")
