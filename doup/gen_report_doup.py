#!/usr/bin/env python3
"""doup usage analysis: downloads / email / schedules / uploads — all from Coralogix.

Downloads, email and schedules go through the same "API Exchange log [ HTTP Method : ...;
URI : ...; Client : ...; Status : ...; Time Taken : ...ms ]" line on subsystem
'doup-v2-service-java-backend', bucketed by URI prefix.

Uploads are asynchronous and have no single log line with both a file id and a duration, so
the flow is stitched together from three signals, joined by file id / nearest timestamp:
  1. start  — "API Exchange log [...URI : /doup/upload/{businessId}/uploadFile?...]" OR
              "...URI : /doup/upload/{businessId}/bulk-upload/ui?...]" (the UI bulk-upload
              flow — same businessId/userId/moduleName query params, different path). Neither
              has a file id yet — it's only in the HTTP response body.
  2. file id — "[BulkUploadPostProcessServiceImpl] performPostBulkUploadProcess for
              fileMetaDataId:<id> ..." — fires for every upload regardless of caching state.
              (An earlier version used "Pushing file status UPLOADED to the cache for file
              id <id>", but that's a cache-miss-only log line — it matched only ~2-4% of
              uploads across every module, confirmed via a per-module match-rate diagnostic,
              not a tolerance-window issue.)
  3. finish — "API Exchange log [...URI : /doup/upload/bulk-import/email-alert/<id>...]",
              called once background processing completes

Verified against a DB export of upload_file_metadata (538 rows/24h): the uploadFile-only query
undercounted by ~66 rows, and ~52 of those were bulk-upload/ui calls — confirming both paths are
needed for "Files Uploaded" to track DB-persisted volume.

Called by doup_runner.py:  html, summary = generate(start_iso, end_iso, today)
"""
import json
import os
import re
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse, parse_qs

import requests

SUBSYSTEM = "doup-v2-service-java-backend"
SLOW_MS = 5000  # calls slower than this are flagged in the "Slow Calls" table — no per-endpoint
                # configured timeout exists for doup (unlike Ambassador's CONFIGURED_TIMEOUTS), so
                # this is one flat threshold across downloads/email/schedules.

CATEGORIES = [
    ("download", "/doup/download/", "Downloads",
     ["/doup/download/event/audit", "/doup/download/file/metadata/event"]),
    ("email", "/doup/email/", "Email", []),
    ("schedule", "/doup/schedule/", "Schedules", []),
]

# start → file-id events must be within this many seconds to be paired (same request handling
# the sample showed a 186ms uploadFile call, so a few seconds of slack covers real variance
# without pairing across unrelated uploads).
START_TO_FILEID_TOLERANCE_SEC = 15

STATUS_LABELS = {
    400: "Bad Request", 401: "Unauthorized", 403: "Forbidden", 404: "Not Found",
    408: "Timeout", 409: "Conflict", 422: "Unprocessable", 429: "Rate Limited",
    500: "Internal Server Error", 502: "Bad Gateway", 503: "Service Unavailable", 504: "Gateway Timeout",
}

_IST = timezone(timedelta(hours=5, minutes=30))


def _to_ist(iso_z):
    try:
        return (datetime.strptime(iso_z, "%Y-%m-%dT%H:%M:%SZ")
                .replace(tzinfo=timezone.utc).astimezone(_IST).strftime("%Y-%m-%d %H:%M IST"))
    except Exception:
        return iso_z


def _epoch_to_ist(ts):
    try:
        return datetime.fromtimestamp(float(ts), timezone.utc).astimezone(_IST).strftime("%H:%M:%S IST")
    except Exception:
        return str(ts)


def escape_html(s):
    return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def fmt_ms(ms):
    try:
        ms = float(ms)
        return f"{ms/1000:.1f}s" if ms >= 1000 else f"{int(ms)}ms"
    except Exception:
        return str(ms)


def fmt_minutes(ms):
    """Upload flow times run from seconds to many minutes, unlike the sub-second HTTP response
    times fmt_ms handles — minutes reads better for this scale, with seconds below one minute."""
    try:
        ms = float(ms)
        return f"{ms/60000:.1f}m" if ms >= 60000 else f"{ms/1000:.0f}s"
    except Exception:
        return str(ms)


def status_badge(code):
    try:
        code = int(code)
    except Exception:
        return f'<span class="badge badge-gray">{escape_html(code)}</span>'
    label = STATUS_LABELS.get(code, "")
    text = f"{code} {label}" if label else str(code)
    cls = "badge-purple" if code in (408, 504) else "badge-red" if code >= 500 else "badge-orange" if code >= 400 else "badge-gray"
    return f'<span class="badge {cls}">{text}</span>'


# ── Coralogix ──────────────────────────────────────────────────────────────

EXTRACT_RE = (r"HTTP Method : (?<method>\S+); URI : (?<uri>.*?); Client : (?<client>\S+); "
              r"Status : (?<status>\d+); Time Taken : (?<time>\d+) ms")


def run_query(label, query, api_key, base, start, end):
    print(f"[{label}] Submitting...", flush=True)
    headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
    payload = {"query": query, "syntax": "QUERY_SYNTAX_DATAPRIME", "startDate": start, "endDate": end}
    try:
        r = requests.post(f"{base}/api/v1/dataprime/background-query", headers=headers, json=payload, timeout=30)
        if not r.ok:
            print(f"[{label}] Submit failed: {r.status_code} {r.text[:1000]!r}", flush=True)
            return []
        qid = r.json().get("queryId")
    except Exception as e:
        print(f"[{label}] Submit failed: {e}", flush=True)
        return []
    if not qid:
        print(f"[{label}] No queryId", flush=True)
        return []

    print(f"[{label}] queryId={qid}, polling...", flush=True)
    deadline = time.time() + 300
    while time.time() < deadline:
        time.sleep(5)
        try:
            sr = requests.post(f"{base}/api/v1/dataprime/background-query/status",
                               headers=headers, json={"queryId": qid}, timeout=30)
            if "terminated" in sr.text.lower():
                break
        except Exception as e:
            print(f"[{label}] Poll error: {e}", flush=True)
    else:
        print(f"[{label}] Timed out", flush=True)
        return []

    print(f"[{label}] Fetching results...", flush=True)
    try:
        dr = requests.post(f"{base}/api/v1/dataprime/background-query/data",
                           headers=headers, json={"queryId": qid}, timeout=60)
        raw = dr.text
    except Exception as e:
        print(f"[{label}] Fetch failed: {e}", flush=True)
        return []

    results = []
    saw_error = False
    for line in raw.strip().splitlines():
        try:
            obj = json.loads(line.strip())
        except Exception:
            continue
        if obj.get("error"):
            saw_error = True
            print(f"[{label}] Query error: {obj['error']}", flush=True)
            continue
        rows = (obj.get("response", {}).get("results", {}) or {}).get("results")
        if rows is None:
            continue
        for row in rows:
            ud = row.get("userData")
            if ud is None:
                results.append(row)
                continue
            if isinstance(ud, str):
                try:
                    ud = json.loads(ud)
                except Exception:
                    continue
            results.append(ud)
    print(f"[{label}] {len(results)} rows", flush=True)
    if not results and not saw_error:
        # 0 rows with no explicit error could mean genuinely no matching logs, or a query that
        # compiled but silently filtered everything (bad field name, bad regex, etc) — this dump
        # is what tells the two apart from the Actions log, since we can't inspect Coralogix directly.
        print(f"[{label}] 0 rows parsed, raw response head: {raw[:500]!r}", flush=True)
    return results


# ── downloads / email / schedules (aggregated) ───────────────────────────────

def category_query(prefix, excludes=()):
    excl = "".join(f"| block $d.message:string.contains('{e}') " for e in excludes)
    return ("source logs "
            f"| filter $l.subsystemname == '{SUBSYSTEM}' "
            "| filter $d.message:string.contains('API Exchange log') "
            f"| filter $d.message:string.contains('{prefix}') "
            f"{excl}"
            f"| extract $d.message:string into $d.p using regexp(e=/{EXTRACT_RE}/) "
            "| filter $d.p.uri != null "
            "| redact $d.p.uri matching /\\b[0-9]+\\b/ to '*' "
            "| create $d.p.path from splitParts($d.p.uri, '?', 1) "
            "| groupby $d.p.path as path, $d.p.status as status aggregate count() as cnt, "
            "avg($d.p.time:number) as avg_ms, max($d.p.time:number) as max_ms "
            "| orderby cnt desc | limit 300")


def _field(r, *names):
    """Try several candidate key spellings for a result field — groupby/choose aliasing in
    DataPrime can come back flattened, dotted, or prefixed depending on the query shape, and we
    have no way to inspect Coralogix's actual response shape outside a live run."""
    for n in names:
        if n in r and r[n] not in (None, ""):
            return r[n]
    return None


def fetch_category(key, prefix, excludes, api_key, base, start, end):
    rows = run_query(f"doup_{key}", category_query(prefix, excludes), api_key, base, start, end)
    parsed = []
    for r in rows:
        path = _field(r, "path", "$d.p.path", "d.p.path") or ""
        status_raw = _field(r, "status", "$d.p.status", "d.p.status") or 0
        cnt = int(float(_field(r, "cnt", "count") or 0))
        try:
            status = int(float(status_raw))
        except Exception:
            continue
        try:
            avg_ms = float(_field(r, "avg_ms") or 0)
        except Exception:
            avg_ms = 0
        try:
            max_ms = float(_field(r, "max_ms") or 0)
        except Exception:
            max_ms = 0
        if path and cnt >= 1:
            parsed.append({"path": path, "status": status, "cnt": cnt, "avg_ms": avg_ms, "max_ms": max_ms})
    if rows and not parsed:
        # the aggregated query came back with rows but none parsed into usable records — field
        # name guesswork failed again; dump the first raw row so the actual shape is visible
        # in the Actions log instead of silently reporting zero.
        print(f"[doup_{key}] {len(rows)} raw rows but 0 parsed — first row: {rows[0]!r}", flush=True)
    return parsed


# ── uploads (row-level, stitched together) ────────────────────────────────────

def _upload_start_query():
    # two entry points persist a file: the plain uploadFile API, and the UI bulk-upload flow
    # (/bulk-upload/ui) — same businessId/userId/moduleName query params on both.
    return ("source logs "
            f"| filter $l.subsystemname == '{SUBSYSTEM}' "
            "| filter $d.message:string.contains('API Exchange log') "
            "| filter $d.message:string.contains('/uploadFile') || $d.message:string.contains('/bulk-upload/ui') "
            f"| extract $d.message:string into $d.p using regexp(e=/{EXTRACT_RE}/) "
            "| filter $d.p.uri != null "
            "| choose $m.timestamp:number as ts, $d.p.uri as uri, $d.p.status as status "
            "| limit 20000")


def _upload_fileid_query():
    # performPostBulkUploadProcess fires for every upload regardless of caching state — the
    # earlier "Pushing file status UPLOADED to the cache" line only logs on a cache miss, which
    # is why it matched only ~2-4% of uploads across every module, not just a slow-tolerance issue.
    # It also fires more than once per file (per-record/retry, not per-upload), which blew past
    # the 20000-row cap on a busy day — groupby collapses that to one (earliest) row per file id.
    return ("source logs "
            f"| filter $l.subsystemname == '{SUBSYSTEM}' "
            "| filter $d.message:string.contains('performPostBulkUploadProcess') "
            r"| extract $d.message:string into $d.p using regexp(e=/fileMetaDataId:\s*(?<fileId>\d+)/) "
            "| filter $d.p.fileId != null "
            "| groupby $d.p.fileId as file_id aggregate min($m.timestamp:number) as ts "
            "| limit 20000")


def _upload_finish_query():
    return ("source logs "
            f"| filter $l.subsystemname == '{SUBSYSTEM}' "
            "| filter $d.message:string.contains('API Exchange log') "
            "| filter $d.message:string.contains('/bulk-import/email-alert/') "
            f"| extract $d.message:string into $d.p using regexp(e=/{EXTRACT_RE}/) "
            "| filter $d.p.uri != null "
            "| choose $m.timestamp:number as ts, $d.p.uri as uri, $d.p.status as status "
            "| limit 20000")


def _upload_failures_query():
    """uploadFile/bulk-upload-ui calls that failed outright (never even got a file id) —
    distinct from a file that got a file id but whose bulk-import/email-alert completion call
    later errored."""
    return ("source logs "
            f"| filter $l.subsystemname == '{SUBSYSTEM}' "
            "| filter $d.message:string.contains('API Exchange log') "
            "| filter $d.message:string.contains('/uploadFile') || $d.message:string.contains('/bulk-upload/ui') "
            f"| extract $d.message:string into $d.p using regexp(e=/{EXTRACT_RE}/) "
            "| filter $d.p.uri != null "
            "| filter $d.p.status:number >= 400 "
            "| choose $m.timestamp:number as ts, $d.p.uri as uri, $d.p.client as client, "
            "$d.p.status as status, $d.p.time as time_ms "
            "| orderby ts desc | limit 500")


def _num(v, default=0.0):
    try:
        return float(v)
    except Exception:
        return default


def _ts_seconds(v):
    """$m.timestamp:number comes back as epoch at whatever sub-second precision Coralogix
    stores (nanoseconds, per its docs) — normalize down to plain epoch seconds so
    START_TO_FILEID_TOLERANCE_SEC and flow_ms math are comparing like units."""
    ts = _num(v)
    while ts > 1e12:
        ts /= 1000.0
    return ts


def _parse_start_rows(rows):
    """Successful (status 200) uploadFile calls -> {ts, business_id, user_id, module_name},
    sorted by ts. This is the authoritative "a file was uploaded" count — the file-id
    cache-push line doesn't fire for every upload, so it can't be used to gate the total."""
    out = []
    for r in rows:
        uri = r.get("uri") or r.get("$d.p.uri") or ""
        ts = _ts_seconds(r.get("ts") or r.get("$m.timestamp"))
        status_raw = r.get("status") or r.get("$d.p.status") or 0
        if not uri or not ts:
            continue
        try:
            status = int(float(status_raw))
        except Exception:
            continue
        if status != 200:
            continue
        q = parse_qs(urlparse(uri).query)
        out.append({
            "ts": ts,
            "business_id": (q.get("businessId") or [""])[0],
            "user_id": (q.get("userId") or [""])[0],
            "module_name": (q.get("moduleName") or [""])[0],
        })
    out.sort(key=lambda x: x["ts"])
    return out


def _parse_fileid_rows(rows):
    out = []
    for r in rows:
        ts = _ts_seconds(r.get("ts") or r.get("$m.timestamp"))
        file_id = r.get("file_id") or r.get("$d.p.fileId") or ""
        if not file_id or not ts:
            continue
        out.append({"ts": ts, "file_id": str(file_id)})
    out.sort(key=lambda x: x["ts"])
    return out


_FILE_ID_IN_PATH = re.compile(r"/bulk-import/email-alert/(\d+)")


def _parse_finish_rows(rows):
    """finish calls -> {file_id: (ts, status)}. If a file id fires more than once, keep the first."""
    out = {}
    for r in rows:
        uri = r.get("uri") or r.get("$d.p.uri") or ""
        ts = _ts_seconds(r.get("ts") or r.get("$m.timestamp"))
        status_raw = r.get("status") or r.get("$d.p.status") or 0
        m = _FILE_ID_IN_PATH.search(uri)
        if not m or not ts:
            continue
        file_id = m.group(1)
        if file_id not in out or ts < out[file_id][0]:
            try:
                status = int(float(status_raw))
            except Exception:
                status = 0
            out[file_id] = (ts, status)
    return out


def _parse_failure_rows(rows):
    """uploadFile calls with status >= 400 -> list of {ts, business_id, user_id, client,
    status, time_ms}, newest first."""
    out = []
    for r in rows:
        uri = r.get("uri") or r.get("$d.p.uri") or ""
        ts = _ts_seconds(r.get("ts") or r.get("$m.timestamp"))
        if not uri or not ts:
            continue
        client = r.get("client") or r.get("$d.p.client") or ""
        status_raw = r.get("status") or r.get("$d.p.status") or 0
        try:
            status = int(float(status_raw))
        except Exception:
            continue
        q = parse_qs(urlparse(uri).query)
        out.append({
            "ts": ts,
            "business_id": (q.get("businessId") or [""])[0],
            "user_id": (q.get("userId") or [""])[0],
            "client": client,
            "status": status,
            "time_ms": _num(r.get("time_ms") or r.get("$d.p.time")),
        })
    out.sort(key=lambda x: x["ts"], reverse=True)
    return out


def _stitch_uploads(start_rows, fileid_rows, finish_map):
    """One record per successful uploadFile call (start_rows is now the authoritative total —
    see _parse_start_rows). For each, look for the file-id cache-push event that followed it
    within tolerance; if found, join the finish call by that file id. A start with no matching
    file-id event (or a file id with no finish call yet) still counts toward the total — it just
    shows up with flow_ms=None ("not finished / unmatched") instead of being excluded.

    O(n*m) over small per-day volumes (hundreds, not the query's 20000 cap) — simplicity over
    cleverness here, since a two-pointer window buys nothing at this scale."""
    files = []
    claimed = [False] * len(fileid_rows)
    matched = 0

    for se in start_rows:
        best_idx = None
        for i, fe in enumerate(fileid_rows):
            if claimed[i]:
                continue
            gap = fe["ts"] - se["ts"]
            if 0 <= gap <= START_TO_FILEID_TOLERANCE_SEC:
                if best_idx is None or fe["ts"] < fileid_rows[best_idx]["ts"]:
                    best_idx = i
        file_id = None
        finish = None
        if best_idx is not None:
            claimed[best_idx] = True
            matched += 1
            file_id = fileid_rows[best_idx]["file_id"]
            finish = finish_map.get(file_id)
        files.append({
            "file_id": file_id,
            "business_id": se["business_id"],
            "user_id": se["user_id"],
            "module_name": se["module_name"],
            "start_ts": se["ts"],
            "finish_ts": finish[0] if finish else None,
            "finish_status": finish[1] if finish else None,
            "flow_ms": (finish[0] - se["ts"]) * 1000 if finish else None,
        })
    orphan_fileids = len(fileid_rows) - matched
    unmatched_starts = len(start_rows) - matched
    return files, orphan_fileids, unmatched_starts


def fetch_uploads(api_key, base, start, end):
    start_rows = _parse_start_rows(run_query("doup_upload_start", _upload_start_query(), api_key, base, start, end))
    fileid_rows = _parse_fileid_rows(run_query("doup_upload_fileid", _upload_fileid_query(), api_key, base, start, end))
    finish_map = _parse_finish_rows(run_query("doup_upload_finish", _upload_finish_query(), api_key, base, start, end))
    failures = _parse_failure_rows(run_query("doup_upload_failures", _upload_failures_query(), api_key, base, start, end))
    files, orphan_fileids, unmatched_starts = _stitch_uploads(start_rows, fileid_rows, finish_map)

    # one-off diagnostic: is the low file-id match rate concentrated in specific module names?
    # (pure Python over already-fetched data — no extra query) helps tell "this module's upload
    # path never logs the cache-push line" from "the 15s tolerance is too tight across the board"
    by_module = {}
    for f in files:
        m = f["module_name"] or "(none)"
        total, matched = by_module.setdefault(m, [0, 0])
        by_module[m][0] += 1
        if f["file_id"]:
            by_module[m][1] += 1
    for m, (total, matched) in sorted(by_module.items(), key=lambda kv: -kv[1][0]):
        print(f"[diag] module={m!r} total={total} matched_file_id={matched} "
              f"({round(matched/total*100) if total else 0}%)", flush=True)

    return {
        "files": files,
        "orphan_fileids": orphan_fileids,       # "UPLOADED to cache" with no uploadFile call in window
        "unmatched_starts": unmatched_starts,    # uploadFile called but no file-id event seen (likely failed early)
        "failures": failures,                    # uploadFile calls that errored outright (never got a file id)
    }


# ── report assembly ───────────────────────────────────────────────────────────

CSS = """
* {margin:0;padding:0;box-sizing:border-box}
body {font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;background:#f5f5f5;color:#333;padding:20px;font-size:13px}
.container {max-width:1400px;margin:0 auto}
h1 {color:#1a1a2e;margin-bottom:5px;font-size:22px}
.subtitle {color:#666;margin-bottom:20px;font-size:13px}
.card {background:#fff;border-radius:8px;padding:20px;margin-bottom:16px;box-shadow:0 1px 3px rgba(0,0,0,0.1)}
.card h2 {color:#1a1a2e;font-size:16px;margin-bottom:12px;border-bottom:2px solid #2980b9;padding-bottom:8px}
table {width:100%;border-collapse:collapse;font-size:12px}
th {background:#2c3e50;color:#fff;padding:6px 8px;text-align:left;font-weight:500;position:sticky;top:0}
td {padding:5px 8px;border-bottom:1px solid #eee}
tr:hover td {background:#f8f9fa}
.badge {display:inline-block;padding:2px 8px;border-radius:12px;font-size:10px;font-weight:600}
.badge-red {background:#fde8e8;color:#e74c3c} .badge-orange {background:#fef3e2;color:#e67e22}
.badge-purple {background:#f3e8fd;color:#8e44ad} .badge-gray {background:#f0f0f0;color:#666}
.stat-grid {display:grid;grid-template-columns:repeat(5,1fr);gap:12px;margin-bottom:16px}
.stat {text-align:center;padding:12px;background:#f8f9fa;border-radius:8px}
.stat .num {font-size:24px;font-weight:700;color:#2980b9}
.stat .num.red {color:#e74c3c} .stat .num.orange {color:#e67e22}
.stat .label {font-size:11px;color:#666;margin-top:4px}
.mono {font-family:monospace;font-size:11px;word-break:break-all}
.scroll-table {max-height:420px;overflow-y:auto}
@media print { body{background:#fff} .card{box-shadow:none;border:1px solid #ddd;page-break-inside:avoid} .scroll-table{max-height:none;overflow:visible} }
"""


def _empty_row(cols, msg="No data"):
    return f'<tr><td colspan="{cols}" style="text-align:center;color:#999">{msg}</td></tr>'


def _category_section(label, rows):
    total = sum(r["cnt"] for r in rows)
    errors = sum(r["cnt"] for r in rows if r["status"] >= 400)
    err_pct = round(errors / total * 100, 1) if total else 0
    weighted_avg = round(sum(r["cnt"] * r["avg_ms"] for r in rows) / total, 0) if total else 0
    max_ms = max((r["max_ms"] for r in rows), default=0)

    by_path = {}
    for r in rows:
        p = by_path.setdefault(r["path"], {"cnt": 0, "errors": 0, "max_ms": 0})
        p["cnt"] += r["cnt"]
        p["max_ms"] = max(p["max_ms"], r["max_ms"])
        if r["status"] >= 400:
            p["errors"] += r["cnt"]
    endpoints = sorted(by_path.items(), key=lambda kv: kv[1]["cnt"], reverse=True)[:30]

    by_status = {}
    for r in rows:
        by_status[r["status"]] = by_status.get(r["status"], 0) + r["cnt"]
    status_sorted = sorted(by_status.items(), key=lambda kv: kv[1], reverse=True)

    slow = sorted([r for r in rows if r["max_ms"] > SLOW_MS], key=lambda r: r["max_ms"], reverse=True)[:20]

    ep_rows = "".join(
        f"<tr><td class='mono'>{escape_html(p)}</td><td>{d['cnt']:,}</td>"
        f"<td>{d['errors']:,}</td><td>{round(d['max_ms']):,}ms</td></tr>"
        for p, d in endpoints
    ) or _empty_row(4)

    status_rows = "".join(
        f"<tr><td>{status_badge(code)}</td><td>{cnt:,}</td>"
        f"<td>{round(cnt/total*100,1) if total else 0}%</td></tr>"
        for code, cnt in status_sorted
    ) or _empty_row(3)

    slow_rows = "".join(
        f"<tr><td class='mono'>{escape_html(r['path'])}</td><td>{status_badge(r['status'])}</td>"
        f"<td>{r['cnt']:,}</td><td>{fmt_ms(r['max_ms'])}</td></tr>"
        for r in slow
    ) or _empty_row(4, "No calls over " + fmt_ms(SLOW_MS))

    return f"""
<div class="card">
<h2>{escape_html(label)}</h2>
<div class="stat-grid">
  <div class="stat"><div class="num">{total:,}</div><div class="label">Total Requests</div></div>
  <div class="stat"><div class="num red">{errors:,}</div><div class="label">Errors (4xx+5xx)</div></div>
  <div class="stat"><div class="num orange">{err_pct}%</div><div class="label">Error Rate</div></div>
  <div class="stat"><div class="num">{fmt_ms(weighted_avg)}</div><div class="label">Avg Response Time</div></div>
  <div class="stat"><div class="num orange">{fmt_ms(max_ms)}</div><div class="label">Max Response Time</div></div>
</div>
<div style="display:flex;gap:16px;flex-wrap:wrap">
  <div style="flex:2;min-width:360px">
    <h3 style="font-size:13px;margin-bottom:6px;color:#555">Top Endpoints</h3>
    <div class="scroll-table"><table>
    <thead><tr><th>Endpoint (ids redacted)</th><th>Count</th><th>Errors</th><th>Max Time</th></tr></thead>
    <tbody>{ep_rows}</tbody></table></div>
  </div>
  <div style="flex:1;min-width:220px">
    <h3 style="font-size:13px;margin-bottom:6px;color:#555">Status Codes</h3>
    <div class="scroll-table"><table>
    <thead><tr><th>Status</th><th>Count</th><th>%</th></tr></thead>
    <tbody>{status_rows}</tbody></table></div>
  </div>
</div>
<h3 style="font-size:13px;margin:12px 0 6px;color:#555">Slow Calls (&gt;{fmt_ms(SLOW_MS)})</h3>
<div class="scroll-table"><table>
<thead><tr><th>Endpoint</th><th>Status</th><th>Count</th><th>Max Time</th></tr></thead>
<tbody>{slow_rows}</tbody></table></div>
</div>"""


def _uploads_section(data):
    files = data["files"]
    total = len(files)
    completed = [f for f in files if f["finish_ts"] is not None]
    incomplete = total - len(completed)
    durations = [f["flow_ms"] for f in completed]
    avg_ms = round(sum(durations) / len(durations), 0) if durations else 0
    max_ms = max(durations, default=0)
    failed = [f for f in completed if f["finish_status"] and f["finish_status"] >= 400]

    by_business = {}
    for f in files:
        b = f["business_id"] or "Unknown"
        d = by_business.setdefault(b, {"cnt": 0, "durations": []})
        d["cnt"] += 1
        if f["flow_ms"] is not None:
            d["durations"].append(f["flow_ms"])
    biz_sorted = sorted(by_business.items(), key=lambda kv: kv[1]["cnt"], reverse=True)[:30]
    biz_rows = "".join(
        f"<tr><td>{escape_html(b)}</td><td>{d['cnt']:,}</td>"
        f"<td>{fmt_minutes(sum(d['durations'])/len(d['durations'])) if d['durations'] else '—'}</td>"
        f"<td>{fmt_minutes(max(d['durations'])) if d['durations'] else '—'}</td></tr>"
        for b, d in biz_sorted
    ) or _empty_row(4)

    recent = sorted(files, key=lambda f: f["start_ts"], reverse=True)[:40]

    def _row(f):
        status = "⏳ not finished / unmatched in window" if f["finish_ts"] is None else status_badge(f["finish_status"])
        dur = fmt_minutes(f["flow_ms"]) if f["flow_ms"] is not None else "—"
        return (f"<tr><td class='mono'>{escape_html(f['file_id']) if f['file_id'] else '—'}</td>"
                f"<td>{escape_html(f['business_id'] or '')}</td>"
                f"<td>{escape_html(f['module_name'] or '')}</td>"
                f"<td>{dur}</td><td>{status}</td></tr>")

    recent_rows = "".join(_row(f) for f in recent) or _empty_row(5, "No uploads in this window")

    failures = data["failures"]

    def _fail_row(r):
        return (f"<tr><td>{_epoch_to_ist(r['ts'])}</td>"
                f"<td>{escape_html(r['business_id'] or '')}</td>"
                f"<td class='mono'>{escape_html(r['client'])}</td>"
                f"<td>{status_badge(r['status'])}</td>"
                f"<td>{fmt_ms(r['time_ms'])}</td></tr>")

    failure_rows = "".join(_fail_row(r) for r in failures[:40]) or _empty_row(5, "No uploadFile failures in this window")

    return f"""
<div class="card">
<h2>Uploads</h2>
<div class="stat-grid" style="grid-template-columns:repeat(6,1fr)">
  <div class="stat"><div class="num">{total:,}</div><div class="label">Files Uploaded</div></div>
  <div class="stat"><div class="num orange">{incomplete:,}</div><div class="label">Not Finished / Unmatched</div></div>
  <div class="stat"><div class="num red">{len(failed):,}</div><div class="label">Finished with Error</div></div>
  <div class="stat"><div class="num red">{len(failures):,}</div><div class="label">uploadFile Failures</div></div>
  <div class="stat"><div class="num">{fmt_minutes(avg_ms)}</div><div class="label">Avg Flow Time</div></div>
  <div class="stat"><div class="num orange">{fmt_minutes(max_ms)}</div><div class="label">Max Flow Time</div></div>
</div>
<div style="display:flex;gap:16px;flex-wrap:wrap">
  <div style="flex:1;min-width:260px">
    <h3 style="font-size:13px;margin-bottom:6px;color:#555">By Business</h3>
    <div class="scroll-table"><table>
    <thead><tr><th>Business ID</th><th>Files</th><th>Avg Flow Time</th><th>Max Flow Time</th></tr></thead>
    <tbody>{biz_rows}</tbody></table></div>
  </div>
  <div style="flex:2;min-width:360px">
    <h3 style="font-size:13px;margin-bottom:6px;color:#555">Most Recent Uploads</h3>
    <div class="scroll-table"><table>
    <thead><tr><th>File ID</th><th>Business</th><th>Module</th><th>Flow Time</th><th>Completion</th></tr></thead>
    <tbody>{recent_rows}</tbody></table></div>
  </div>
</div>
<h3 style="font-size:13px;margin:12px 0 6px;color:#555">uploadFile Failures (status &ge; 400)</h3>
<div class="scroll-table"><table>
<thead><tr><th>Time (IST)</th><th>Business</th><th>Client</th><th>Status</th><th>Time Taken</th></tr></thead>
<tbody>{failure_rows}</tbody></table></div>
<p style="color:#999;font-size:11px;margin-top:8px">
Files Uploaded = every successful (status 200) uploadFile call in this window — not gated by the file-id
cache-push line below, which doesn't fire for every upload. Flow time = time between the uploadFile
request and the bulk-import/email-alert completion call for the same file id, for the subset where both
could be matched (within {START_TO_FILEID_TOLERANCE_SEC}s).
{data['unmatched_starts']:,} of the uploadFile calls above had no matching file-id event in this window
(flow time unknown — shown as "not finished / unmatched");
{data['orphan_fileids']:,} "file id" events in this window didn't match any uploadFile call (likely started
just before the window).
</p>
</div>"""


def generate(start_iso, end_iso, today, api_key=None, base=None):
    """Returns (html, summary). summary has per-category + upload totals for the Slack message."""
    api_key = api_key or os.environ["CORALOGIX_API_KEY"]
    base = base or os.environ.get("CORALOGIX_BASE_URL", "https://api.cx498.coralogix.com")

    cat_rows = {}
    for key, prefix, _label, excludes in CATEGORIES:
        cat_rows[key] = fetch_category(key, prefix, excludes, api_key, base, start_iso, end_iso)

    upload_data = fetch_uploads(api_key, base, start_iso, end_iso)

    generated_ts = datetime.now(_IST).strftime("%Y-%m-%d %H:%M:%S IST")
    sections = "".join(_category_section(label, cat_rows[key]) for key, _prefix, label, _ex in CATEGORIES)
    uploads_html = _uploads_section(upload_data)

    completed = [f for f in upload_data["files"] if f["finish_ts"] is not None]
    durations = [f["flow_ms"] for f in completed]

    summary = {
        "today": today,
        "period": f"{_to_ist(start_iso)} → {_to_ist(end_iso)}",
        "categories": {
            key: {
                "total": sum(r["cnt"] for r in cat_rows[key]),
                "errors": sum(r["cnt"] for r in cat_rows[key] if r["status"] >= 400),
            }
            for key, _p, _l, _ex in CATEGORIES
        },
        "uploads_total": len(upload_data["files"]),
        "uploads_incomplete": len(upload_data["files"]) - len(completed),
        "uploads_avg_ms": round(sum(durations) / len(durations), 0) if durations else 0,
    }

    html = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>doup Usage Analysis</title><style>{CSS}</style></head>
<body><div class="container">
<h1>doup Usage Analysis</h1>
<div class="subtitle">Period: {_to_ist(start_iso)} &mdash; {_to_ist(end_iso)} &nbsp;|&nbsp; Service: {SUBSYSTEM} &nbsp;|&nbsp; Generated: {generated_ts}</div>
{sections}
{uploads_html}
</div></body></html>"""

    os.makedirs("reports", exist_ok=True)
    out_path = f"reports/doup-analysis-{today}.html"
    with open(out_path, "w") as f:
        f.write(html)
    summary["report_path"] = out_path
    print(f"Report: {out_path}", flush=True)
    return html, summary
