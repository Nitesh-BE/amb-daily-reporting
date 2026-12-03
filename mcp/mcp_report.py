#!/usr/bin/env python3
"""ReportPulse MCP usage report in the sample dashboard's format, scoped to accounts and users.

Pulls from Coralogix (DataPrime) in 7-day chunks, checks every chunk against an independent
control count, and fills mcp/dashboard_template.html (the sample dashboard + an Accounts tab).

  python3 mcp/mcp_report.py --start 2026-11-01 --end 2026-11-30
  python3 mcp/mcp_report.py --start 2026-11-01 --end 2026-11-30 --biz 950782,261968 --users 163662

Scope filters combine with AND; blank or `all` = no restriction. Account and user filters apply to
the account / authenticated-user views. Tool calls, tools, agents and the per-user tool-call
estimates always cover all users: the tool-call log line carries no account or user id.
Needs CORALOGIX_API_KEY (+ optional CORALOGIX_BASE_URL). Python 3.9+, standard library only.
"""
import argparse, collections, datetime as dt, hashlib, json, os, re, sys, time
import urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
TEMPLATE = os.path.join(HERE, "dashboard_template.html")

APP = "source logs | filter $l.applicationname == 'report-pulse-service-python'"
CALL = APP + " | filter $d.request_headers['mcp-method'] == 'tools/call'"
CI = "$d.request_body.params._meta['io.modelcontextprotocol/clientInfo']"
DAY = "$m.timestamp.formatTimestamp('%Y-%m-%d')"
AUTH = APP + " | filter $d.file_name == 'auth_middleware.py' | filter $d.message:string.startsWith('Token validated')"
LIMIT = 12000
FIRST_LOG, USER_IDS_FROM, BN_FROM = "2026-08-01", "2026-09-09", "2026-09-25"

# business_number (from 2026-09-25) and business_name (not logged yet) are optional groups, so older
# and future log lines both match; a name column appears in the report only once names are logged.
AUTH_RE = (r"authenticated user: (?<em>\S+) \(business=(?<biz>\d+), user=(?<uid>\d+)"
           r"(?:, business_number=(?<bn>\d+))?(?:, business_name=(?<bname>[^)]*))?\)")

QUERIES = {
    "tools": CALL + f" | groupby {DAY} as day, $d.request_headers['mcp-name'] as tool aggregate count() as calls | limit {LIMIT}",
    "agents": CALL + f" | groupby {DAY} as day, {CI}.name as client, $d.request_headers['x-anthropic-client'] as xac,"
                     f" $d.request_headers['user-agent'] as ua aggregate count() as calls | limit {LIMIT}",
    "auth": AUTH + f" | extract $d.message:string into $d.u using regexp(e=/{AUTH_RE}/)"
                   f" | filter $d.u.uid != null | groupby {DAY} as day, $d.u.uid as uid, $d.u.biz as biz,"
                   f" $d.u.bn as bn, $d.u.bname as bname, $d.u.em as em aggregate count() as reqs | limit {LIMIT}",
    "sessions": CALL + f" | filter $d.request_body.params._meta['com.anthropic/session'] != null"
                       f" | groupby {DAY} as day, $d.request_body.params._meta['com.anthropic/session'] as session"
                       f" aggregate count() as calls | limit {LIMIT}",
    # estimate input: backend calls tagged with tool-name + (masked) user-email
    "backend": APP + " | filter $d.file_name == 'http_client_config.py' | filter $d.message:string.startsWith('Calling external API')"
                     " | extract $d.message:string into $d.t using regexp(e=/'tool-name': '(?<tool>[^']+)'/)"
                     " | extract $d.message:string into $d.e using regexp(e=/'user-email': '(?<email>[^']+)'/)"
                     f" | filter $d.t.tool != null | groupby {DAY} as day, $d.e.email as email, $d.t.tool as tool"
                     f" aggregate count() as backend_calls | limit {LIMIT}",
    # controls: independent shapes, only used to verify the pulls above
    "ctl_calls": CALL + f" | groupby {DAY} as day aggregate count() as n | limit {LIMIT}",
    "ctl_auth": AUTH + f" | groupby {DAY} as day aggregate count() as n | limit {LIMIT}",
}
QUERY_NAMES = {"tools": "Calls per tool (exact)", "agents": "AI agents (exact)", "auth": "Accounts and authenticated users",
               "sessions": "Agent sessions", "backend": "User → tool attribution (estimate input)",
               "ctl_calls": "Control: tool calls per day", "ctl_auth": "Control: authenticated lines per day"}

XAC = {"Cowork": "Claude Cowork", "ClaudeCode": "Claude Code (hosted)", "ClaudeArtifacts": "Claude Artifacts",
       "ClaudeAI": "Claude.ai chat", "ClaudeDesign": "Claude Design", "PersonalAgent": "Claude Personal Agent"}


def agent_name(client, xac, ua):
    if xac in XAC: return XAC[xac]
    if client and client.startswith("openai-mcp (Codex)"): return "OpenAI Codex"
    if client and client.startswith("openai-mcp"): return "OpenAI MCP client"
    if client == "claude-code" or (ua or "").startswith("claude-code/"): return "Claude Code (local CLI / VS Code)"
    if client == "Slack MCP Client": return "Slack MCP client"
    if ua == "undici": return "Unidentified (Node 'undici' client)"
    return "Unidentified (no client header)"


# ----------------------------------------------------------------------------- Coralogix
TOKEN = hashlib.sha1(os.urandom(8)).hexdigest()[:6]


def bust(q):
    """Fresh output column names per run: Coralogix once returned silently-empty results for repeated query text."""
    head, sep, tail = q.rpartition("| groupby")
    return head + sep + re.sub(r"\bas (\w+)", lambda m: f"as {m.group(1)}_{TOKEN}", tail)


def unbust(rows):
    suf = "_" + TOKEN
    return [{(k[:-len(suf)] if k.endswith(suf) else k): v for k, v in r.items()} for r in rows]


class QueryError(RuntimeError):
    pass


def cx_query(query, start, end, tier, key, base):
    body = json.dumps({"query": query, "metadata": {"tier": tier, "syntax": "QUERY_SYNTAX_DATAPRIME",
                       "startDate": start, "endDate": end, "defaultSource": "logs"}}).encode()
    req = urllib.request.Request(base.rstrip("/") + "/api/v1/dataprime/query", data=body, method="POST", headers={
        "Authorization": "Bearer " + key, "Content-Type": "application/json",
        "User-Agent": "mcp-usage-report/2.0"})   # Cloudflare blocks the default Python UA (error 1010)
    for attempt in range(7):
        try:
            resp = urllib.request.urlopen(req, timeout=170); break
        except urllib.error.HTTPError as e:
            if e.code in (429, 502, 503, 504) and attempt < 6:
                time.sleep(min(int(e.headers.get("Retry-After", 0) or 0) or 15 * 2 ** attempt, 180)); continue
            raise QueryError(f"Coralogix HTTP {e.code}: {e.read()[:300].decode('utf-8', 'replace')}")
        except (urllib.error.URLError, TimeoutError) as e:
            if attempt < 6: time.sleep(10 * (attempt + 1)); continue
            raise QueryError(f"Coralogix unreachable: {e}")
    rows = []
    with resp:
        for line in resp:
            line = line.strip()
            if not line: continue
            obj = json.loads(line)
            if "error" in obj: raise QueryError(f"Coralogix query error: {json.dumps(obj['error'])[:300]}")
            for res in obj.get("result", {}).get("results", []):
                ud = res.get("userData"); rows.append(json.loads(ud) if isinstance(ud, str) else ud)
    return rows


def pull(first, last, tier, key, base, cache_dir=None, workers=2, progress=None):
    """Every dataset for [first, last] in 7-day chunks; a chunk that hits the row limit is re-run day by day.
    Completed past chunks are cached on disk, so repeat runs over the same weeks are fast."""
    today = dt.datetime.now(dt.timezone.utc).date()
    jobs, d = [], first
    while d <= last:
        e = min(d + dt.timedelta(days=6), last)
        jobs += [(name, d, e) for name in QUERIES]; d = e + dt.timedelta(days=1)
    done = [0]

    def one(name, a, b):
        cf = os.path.join(cache_dir, f"{name}_{a}_{b}.json") if cache_dir and b < today else None
        if cf and os.path.exists(cf):
            with open(cf) as f: return json.load(f)
        rows = unbust(cx_query(bust(QUERIES[name]), f"{a}T00:00:00Z", f"{b + dt.timedelta(days=1)}T00:00:00Z", tier, key, base))
        if len(rows) >= LIMIT:
            if a == b: raise QueryError(f"{name} {a}: {len(rows)} rows = query limit even for one day")
            rows, x = [], a
            while x <= b:
                rows += one(name, x, x); x += dt.timedelta(days=1)
        if cf:
            os.makedirs(cache_dir, exist_ok=True)
            with open(cf, "w") as f: json.dump(rows, f)
        return rows

    def run(job):
        rows = one(*job)
        done[0] += 1
        if progress: progress(done[0], len(jobs), job)
        return job[0], rows

    data = {n: [] for n in QUERIES}
    with ThreadPoolExecutor(workers) as ex:
        for name, rows in ex.map(run, jobs): data[name] += rows
    return data


def per_day(rows, k):
    c = collections.Counter()
    for r in rows: c[r["day"]] += r[k]
    return c


def verify(data, last, partial_last):
    """Detailed pulls must equal the independent control counts, day by day."""
    bad, ctl = [], per_day(data["ctl_calls"], "n")
    for name in ("tools", "agents"):
        got = per_day(data[name], "calls")
        bad += [f"{name} {d}: {got.get(d, 0)} vs control {ctl.get(d, 0)}"
                for d in sorted(set(ctl) | set(got)) if abs(got.get(d, 0) - ctl.get(d, 0)) > (5 if partial_last and d == str(last) else 0)]
    got, raw = per_day(data["auth"], "reqs"), per_day(data["ctl_auth"], "n")
    for d in sorted(set(raw) | set(got)):
        if d < USER_IDS_FROM: continue        # older lines carry no user id, by design
        if abs(got.get(d, 0) - raw.get(d, 0)) > (5 if partial_last and d == str(last) else 0):
            bad.append(f"auth {d}: {got.get(d, 0)} vs control {raw.get(d, 0)}")
    return bad


# ----------------------------------------------------------------------------- model
def parse_ids(text, what):
    if text is None or str(text).strip().lower() in ("", "all"): return None
    out = set()
    for tok in re.split(r"[,\s]+", str(text).strip()):
        if not tok: continue
        if not tok.isdigit(): raise ValueError(f"{what}: '{tok}' is not a number")
        out.add(int(tok))
    return out or None


def scope_text(biz, users, bn=None):
    f = lambda s, one, many: f"all {many}" if s is None else (f"{one} " if len(s) == 1 else f"{many} ") + ", ".join(map(str, sorted(s)[:10])) + (f" … (+{len(s) - 10})" if len(s) > 10 else "")
    return f(biz, "business id", "business ids") + " · " + f(bn, "business number", "business numbers") + " · " + f(users, "user", "users")


def internal(email):
    return 1 if re.search(r"@birdeye", (email or "").lower()) else 0


def build(data, lo, hi, biz, users, generated, window_label, notes, partial_last, bn=None):
    days = [(lo + dt.timedelta(n)).isoformat() for n in range((hi - lo).days + 1)]
    di = {d: i for i, d in enumerate(days)}
    inwin = lambda r: r["day"] in di

    tools, ti = [], {}
    def tid(name):
        name = name or "(unknown)"
        if name not in ti: ti[name] = len(tools); tools.append(name)
        return ti[name]

    toolDay = collections.Counter()
    for r in data["tools"]:
        if inwin(r): toolDay[(di[r["day"]], tid(r["tool"]))] += r["calls"]
    calls_total = sum(toolDay.values())

    # agents: identified ones first by volume, colour slots 1..6 for the biggest identified clients
    araw = [(r, agent_name(r.get("client"), r.get("xac"), r.get("ua"))) for r in data["agents"] if inwin(r)]
    atot = collections.Counter()
    for r, n in araw: atot[n] += r["calls"]
    names = sorted(atot, key=lambda n: (n.startswith("Unidentified"), -atot[n], n))
    agents, ai, slot = [], {}, 0
    for n in names:
        ident = not n.startswith("Unidentified")
        s = 0
        if ident and slot < 6: slot += 1; s = slot
        group = "Claude" if n.startswith("Claude") else "OpenAI" if n.startswith("OpenAI") else "Other"
        ai[n] = len(agents); agents.append({"name": n, "slot": s, "group": group, "ident": ident})
    agentDay, agentRaw = collections.Counter(), collections.Counter()
    for r, n in araw:
        d, a = di[r["day"]], ai[n]
        agentDay[(d, a)] += r["calls"]
        agentRaw[(d, r.get("client") or "", r.get("xac") or "", r.get("ua") or "", a)] += r["calls"]

    sess_ids, sessions = {}, set()
    for r in data["sessions"]:
        if inwin(r): sessions.add((di[r["day"]], sess_ids.setdefault(r["session"], len(sess_ids))))

    # accounts / authenticated users (scoped)
    acct, acct_i, bns, bn_i, auth, auth_i = [], {}, [], {}, [], {}
    acctDay, authDay = collections.Counter(), collections.Counter()
    seen_biz, seen_bn, seen_users = set(), set(), set()
    for r in data["auth"]:
        if not inwin(r): continue
        b, u = int(r["biz"]), int(r["uid"])
        bnum = int(r["bn"]) if r.get("bn") else 0
        if biz is not None and b not in biz: continue
        if bn is not None and bnum not in bn: continue
        if users is not None and u not in users: continue
        seen_biz.add(b); seen_bn.add(bnum); seen_users.add(u)
        name = (r.get("bname") or "").strip()
        if b not in acct_i: acct_i[b] = len(acct); acct.append([b, name])
        elif name and not acct[acct_i[b]][1]: acct[acct_i[b]][1] = name
        if u not in auth_i: auth_i[u] = len(auth); auth.append([u, r.get("em") or "", internal(r.get("em"))])
        bi = -1
        if r.get("bn"):
            if bnum not in bn_i: bn_i[bnum] = len(bns); bns.append([bnum, acct_i[b]])
            bi = bn_i[bnum]
        d = di[r["day"]]
        acctDay[(d, acct_i[b], auth_i[u], bi)] += r["reqs"]
        authDay[(d, auth_i[u])] += r["reqs"]

    # estimated per-user tool calls (masked emails; not filterable by account/user)
    callers, ci, outDay = [], {}, collections.Counter()
    for r in data["backend"]:
        if not inwin(r) or not r.get("email"): continue
        e = r["email"]
        if e not in ci: ci[e] = len(callers); callers.append([e, internal(e)])
        outDay[(di[r["day"]], ci[e], tid(r["tool"]))] += r["backend_calls"]
    backend_total = sum(outDay.values())

    scoped = biz is not None or bn is not None or users is not None
    unmatched = sorted((biz or set()) - seen_biz) + sorted((bn or set()) - seen_bn) + sorted((users or set()) - seen_users)
    return {
        "generated": generated, "days": days, "tools": tools,
        "toolDay": [[d, t, c] for (d, t), c in sorted(toolDay.items())],
        "agents": agents,
        "agentDay": [[d, a, c] for (d, a), c in sorted(agentDay.items())],
        "agentRaw": [[d, c, x, u, a, n] for (d, c, x, u, a), n in sorted(agentRaw.items())],
        "sessions": sorted([list(x) for x in sessions]),
        "auth": auth, "authDay": [[d, u, c] for (d, u), c in sorted(authDay.items())],
        "acct": acct, "bns": bns,
        "acctDay": [[d, a, u, b, c] for (d, a, u, b), c in sorted(acctDay.items())],
        "callers": callers, "outDay": [[d, u, t, b] for (d, u, t), b in sorted(outDay.items())],
        "queries": [{"name": QUERY_NAMES[k], "q": v.replace(" | ", "\n| ")} for k, v in QUERIES.items()],
        "title": "ReportPulse MCP — usage " + (f"{days[0]}" if len(days) == 1 else f"{days[0]} → {days[-1]}"),
        "windowLabel": window_label, "scoped": scoped, "scopeText": scope_text(biz, users, bn),
        "notes": notes + ([f"No activity in this window for: {', '.join(map(str, unmatched))}."] if unmatched else []),
        "unmatched": unmatched, "partialLast": partial_last,
        "backendRatio": f"{backend_total / calls_total:.2f}" if calls_total else "—",
    }


def render(model):
    with open(TEMPLATE, encoding="utf-8") as f: tpl = f.read()
    data = json.dumps(model, separators=(",", ":"), ensure_ascii=False).replace("</", "<\\/")
    title = model["title"].replace("&", "&amp;").replace("<", "&lt;")
    return tpl.replace("__TITLE__", title).replace("__DATA__", data)


# ----------------------------------------------------------------------------- summary
def top(counter, n=5):
    return sorted(counter.items(), key=lambda kv: (-kv[1], str(kv[0])))[:n]


def summary(model, top_users=0):
    """Plain numbers for the Slack message."""
    M = model
    acct_req, user_req = collections.Counter(), collections.Counter()
    for d, a, u, b, c in M["acctDay"]: acct_req[a] += c; user_req[u] += c
    tool_c, agent_c = collections.Counter(), collections.Counter()
    for d, t, c in M["toolDay"]: tool_c[M["tools"][t]] += c
    for d, a, c in M["agentDay"]: agent_c[M["agents"][a]["name"]] += c
    lab = lambda a: str(M["acct"][a][0]) + (f" {M['acct'][a][1]}" if M["acct"][a][1] else "")
    return {
        "calls": sum(tool_c.values()), "accounts": len(M["acct"]), "users": len(M["auth"]),
        "internal": sum(1 for u in M["auth"] if u[2]), "requests": sum(acct_req.values()), "bns": len(M["bns"]),
        "top_accounts": [(lab(a), n) for a, n in top(acct_req, 5)],
        "top_users": [(M["auth"][u][1], n) for u, n in top(user_req, top_users)] if top_users else [],
        "top_tools": top(tool_c, 5), "top_agents": top(agent_c, 4),
    }


# ----------------------------------------------------------------------------- entry
def generate(start, end, biz=None, users=None, window_label=None, tier="TIER_ARCHIVE", bn=None,
             cache_dir=".mcp_usage_cache", key=None, base=None, progress=None, verify_counts=True):
    """Returns (html, model, problems). Raises ValueError for bad input, QueryError for API trouble."""
    key = key or os.environ.get("CORALOGIX_API_KEY")
    base = base or os.environ.get("CORALOGIX_BASE_URL") or os.environ.get("CORALOGIX_API_BASE_URL") or "https://api.cx498.coralogix.com"
    if not key: raise ValueError("CORALOGIX_API_KEY is not set")
    today = dt.datetime.now(dt.timezone.utc).date()
    first, last = dt.date.fromisoformat(start), dt.date.fromisoformat(end)
    if last < first: raise ValueError("end date is before start date")
    if last > today: raise ValueError("end date is in the future")
    first = max(first, dt.date.fromisoformat(FIRST_LOG))
    if last < first: raise ValueError(f"the MCP has no logs before {FIRST_LOG}")
    partial_last = last == today

    notes = []
    if first.isoformat() < USER_IDS_FROM:
        notes.append(f"Accounts and user ids are only logged from {USER_IDS_FROM}; earlier authenticated requests cannot be attributed, so account and user figures start there.")
    if first.isoformat() < BN_FROM:
        notes.append(f"Business numbers (locations) are only logged from {BN_FROM}" +
                     ("; the business-number filter cannot match requests before then." if bn is not None else "."))

    data = pull(first, last, tier, key, base, cache_dir or None, progress=progress)
    problems = verify(data, last, partial_last) if verify_counts else []

    # "since launch": start the charts at the first day with any traffic
    if start <= FIRST_LOG:
        active = sorted({r["day"] for r in data["ctl_calls"]} | {r["day"] for r in data["ctl_auth"]})
        if active: first = max(first, dt.date.fromisoformat(active[0]))

    generated = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    label = window_label or ("Whole window" if first != last else "Day")
    model = build(data, first, last, biz, users, generated, label, notes, partial_last, bn)
    return render(model), model, problems


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", required=True); ap.add_argument("--end")
    ap.add_argument("--biz", help="business id(s), the short account id: one, comma-separated, or all")
    ap.add_argument("--bn", help="business number(s), the long location id (logged since 2026-09-25): one, comma-separated, or all")
    ap.add_argument("--users", help="user id(s): one, comma-separated, or all")
    ap.add_argument("--label", help="name of the window shown in the report, e.g. 'Last 30 days'")
    ap.add_argument("--out"); ap.add_argument("--cache-dir", default=".mcp_usage_cache")
    ap.add_argument("--tier", default="TIER_ARCHIVE", choices=["TIER_ARCHIVE", "TIER_FREQUENT_SEARCH"])
    ap.add_argument("--no-verify", action="store_true")
    a = ap.parse_args(argv)
    end = a.end or a.start
    try:
        biz, bn, users = parse_ids(a.biz, "business id"), parse_ids(a.bn, "business number"), parse_ids(a.users, "user id")
        prog = lambda i, n, job: print(f"[{i}/{n}] {job[0]} {job[1]}..{job[2]}", file=sys.stderr, flush=True)
        html, model, problems = generate(a.start, end, biz, users, a.label, a.tier, bn=bn, cache_dir=a.cache_dir, progress=prog, verify_counts=not a.no_verify)
    except (ValueError, QueryError) as e:
        sys.exit(str(e))
    if problems:
        print("VERIFICATION FAILED:\n  " + "\n  ".join(problems[:15]), file=sys.stderr)
        return 2
    out = a.out or f"mcp_usage_{model['days'][0]}_{model['days'][-1]}.html"
    with open(out, "w", encoding="utf-8") as f: f.write(html)
    s = summary(model)
    print(f"wrote {out}: {s['calls']:,} tool calls · {s['accounts']:,} accounts · {s['users']:,} users · {s['requests']:,} authenticated requests", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
