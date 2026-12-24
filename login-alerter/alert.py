#!/usr/bin/env python3
"""login-alerter: posts a Slack alert when calls in the Birdeye dashboard login flow fail.

Runs every 5 minutes. Reads Coralogix (fixed DataPrime queries), derives the reason with regexes,
posts new failures to Slack. No new failures = no message. No AI at runtime.

  python alert.py                                   live run (Slack + state)
  python alert.py --dry-run                         print the TSV only: no Slack, no state
  python alert.py --dry-run --start 2026-12-24T05:00:00Z --end 2026-12-24T06:00:00Z

Python 3.10+, standard library + requests. See README.md for setup and scheduling.
"""
import argparse
import fcntl
import json
import os
import re
import sys
import time
import traceback
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

import requests

# ───────────────────────────── config (all from env) ─────────────────────────────


def _int(name, default):
    return int(os.environ.get(name) or default)


def _set(name, default):
    raw = os.environ.get(name)
    return {x.strip() for x in (default if raw is None else raw).split(",") if x.strip()}


CX_KEY = os.environ.get("CORALOGIX_API_KEY", "").strip()
CX_URL = os.environ.get("CORALOGIX_API_BASE_URL", "").strip().rstrip("/")
SLACK_BOT_TOKEN = os.environ.get("SLACK_BOT_TOKEN", "").strip()
SLACK_CHANNEL_ID = os.environ.get("SLACK_CHANNEL_ID", "").strip()
SLACK_WEBHOOK_URL = os.environ.get("SLACK_WEBHOOK_URL", "").strip()
STATE_FILE = os.environ.get("STATE_FILE") or "login_alerter_state.json"

LAG_MIN = _int("LAG_MIN", 10)                  # window end = now - LAG_MIN
LOOKBACK_MIN = _int("LOOKBACK_MIN", 30)        # logs reached the archive up to 30 min late on 23-24 Dec 2026
INTERVAL_MIN = _int("INTERVAL_MIN", 5)         # must match the schedule
MAX_CATCHUP_MIN = _int("MAX_CATCHUP_MIN", 60)  # after missed runs, reach back at most this far
ALERT_MIN_COUNT = _int("ALERT_MIN_COUNT", 1)
IGNORE_CODES_ENV = _set("IGNORE_CODES", "1003")               # e.g. "1003,2163" also mutes locked accounts
GATEWAY_IGNORE_STATUS = _set("GATEWAY_IGNORE_STATUS", "429")  # gateway rate limiting is noise

ROW_LIMIT = 5000
TRACES_PER_QUERY = 25
STATE_TTL = 2 * 3600
FAILURE_POST_EVERY = 30 * 60
MAX_SLACK_GROUPS = 15
BLOCK_LIMIT = 3000

# ───────────────────────────── queries ─────────────────────────────
# Q1-Q3 are verified against production. Re-test on Coralogix before changing them.

AMBASSADOR = "ambassador-v2-service-java-backend"

Q1 = ("source logs | filter $l.applicationname == 'ambassador-v2-service-java-backend' && $d.logger_name == 'jsonLogger' "
      "| filter $d.uri == '/ambassador/user/login' || $d.uri == '/ambassador/user/login-details' "
      "|| $d.uri == '/ambassador/user/login/external' || $d.uri.startsWith('/ambassador/user/id/') "
      "|| $d.uri.startsWith('/ambassador/business/detail/') "
      "| filter $d.http_status >= 400 && $d.http_status != 401 "
      "| choose $m.timestamp as ts, $d.http_method as method, $d.uri as uri, $d.http_status as status, "
      "$d.response_time as ms, $d.requestId as requestId, $d.trace_id as traceId")

Q2 = ("source logs | filter $l.applicationname == 'ambassador-v2-service-java-backend' "
      "|| $l.applicationname.startsWith('corebusiness') | filter {traces} | filter $d.level:string == 'ERROR' "
      "| choose $m.timestamp as ts, $l.applicationname as app, $d.trace_id as traceId, $d.logger_name as logger, "
      "$d.message:string as message, $d.exception_type as exType, $d.stack_trace as stack")

# The message also carries request headers: only path, status and method are ever taken out of it.
Q3 = ("source logs | filter $l.applicationname == 'armor-internal-v2-service-java-backend' "
      "|| $l.applicationname == 'armor-api-v2-service-java-backend' "
      "| filter $d.message:string.startsWith('[G.Filter] * Resp.') && $d.message:string.contains('R.URI ::') "
      "| filter $d.message:string.contains('/resources/v1/user/login') || $d.message:string.contains('/resources/v2/user/login') "
      "|| $d.message:string.contains('/resources/v1/user/id/') || $d.message:string.contains('/resources/v1/business/detail/') "
      "| choose $m.timestamp as ts, $l.applicationname as app, $d.trace_id as traceId, $d.message:string as message")

# Q4 checks what really happened to a call that only Armor seems to have logged (see gateway_rows).
Q4 = ("source logs | filter $l.applicationname.startsWith('ambassador') || $l.applicationname.startsWith('corebusiness') "
      "| filter {traces} | filter $d.logger_name == 'jsonLogger' || $d.level:string == 'ERROR' "
      "| choose $m.timestamp as ts, $l.applicationname as app, $d.trace_id as traceId, $d.logger_name as logger, "
      "$d.level:string as level, $d.uri as uri, $d.http_status as status, "
      "$d.message:string as message, $d.exception_type as exType, $d.stack_trace as stack")

LOGIN_URI = re.compile(r"/ambassador/user/login|/ambassador/user/login-details|/ambassador/user/login/external"
                       r"|/ambassador/user/id/[^/]+|/ambassador/business/detail/[^/]+")
ARMOR_LINE = re.compile(r"R\.URI :: (\S+) \[Status :: (\d+) \] type :: (\w+)")
WEBFORM_LOGIN = "/resources/v1/user/login"      # goes to /ambassador/webform/user/login; dashboard logins use v2
ARMOR_PATH = re.compile(r"^/resources/v[12]/(user/login(-details|/external)?|user/id/[^/]+|business/detail/[^/]+)$")

# ───────────────────────────── reference classifier (kept as supplied) ─────────────────────────────

HOSTS = [('corebusiness','Core (business)'),('bizappsapi','Bizapps'),('social','Social'),('bam','BAM'),('leadgen','LeadGen'),('review','Review')]
EMAIL = re.compile(r'[\w.+*-]+@[\w.*-]+\.\w+')
UUID = re.compile(r'[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}')
REST = re.compile(r'(\d{3})\s+on\s+(GET|POST|PUT|DELETE|PATCH)\s+request for "(https?://[^/"]+)([^"?]*)[^"]*":\s*"(\{.*?\})"', re.S)
EXT = re.compile(r'ExternalCallException occurred in system (\w+): ErrorResponse\(code=(\d+), message=(.*?), errorAttributes')
CUS = re.compile(r'Custom Exception occurred with errorCode :(\d+) errorCode and message:\s*(.*)')
IGNORE_CODES = {'1003'}   # env IGNORE_CODES overrides, e.g. "1003,2163"
IGNORE_TEXT = re.compile(r'user name or password is not valid', re.I)

def scrub(s):
    return UUID.sub('<uuid>', EMAIL.sub('<email>', s or '')).replace('\t',' ').replace('\n',' ').strip()
def host_name(host):
    return next((n for k, n in HOSTS if k in host), host)

def classify(lines):          # lines = Q2 rows of ONE traceId
    lines = sorted(lines, key=lambda x: x['ts'])
    system = reason = code = None; root = ''
    for l in lines:           # Core root cause = LAST "Caused by:" line, else first stack line
        if l['app'].startswith('corebusiness') and 'APIExceptionHandler' in l['logger']:
            st = l.get('stack') or l.get('message') or ''
            cb = [x for x in st.split('\n') if x.startswith('Caused by:')]
            root = (cb[-1][len('Caused by: '):] if cb else st.split('\n')[0]).split('\tat ')[0][:200]; break
    for l in lines:           # 1) first failing downstream REST call made by Ambassador
        if l['app'].startswith('ambassador') and 'GenericRestClientServiceImpl' in l['logger']:
            m = REST.search(l.get('stack') or '')
            if m:
                _, meth, host, path, body = m.groups()
                system = f"{host_name(host)} ({meth} {re.sub(r'/[0-9]+', '/{id}', path)})"
                try:
                    b = json.loads(body); code = str(b.get('code'))
                    reason = f"code {code}: {b.get('message') or root or '(no message)'}"
                except Exception:
                    reason = body[:120]
                break
    if not reason:
        for l in lines:       # 2) Ambassador exception-handler lines
            if l['app'].startswith('ambassador') and 'AmbassadorExceptionHandler' in l['logger']:
                m = EXT.search(l.get('message') or '')
                if m: system, code, reason = m.group(1).title(), m.group(2), f"code {m.group(2)}: {m.group(3)}"; break
                m = CUS.search(l.get('message') or '')
                if m and m.group(1) != '5001': system, code, reason = 'Ambassador', m.group(1), f"code {m.group(1)}: {m.group(2)}"; break
    if not reason:
        for l in lines:       # 3) Ambassador's own exception (e.g. userId "undefined")
            if l['app'].startswith('ambassador') and l.get('stack'):
                first = l['stack'].split('\n')[0].split(': ', 1)[-1][:200]
                system = 'Ambassador (self)'
                reason = (l['exType'].split('.')[-1] + ': ' if l.get('exType') else '') + first; break
    return {'system': scrub(system or 'UNKNOWN'), 'reason': scrub(reason or 'no ERROR log found'),
            'code': code, 'root_cause': scrub(root)}

def is_ignored(c, ignore_codes=IGNORE_CODES):
    return (c['code'] in ignore_codes) or bool(IGNORE_TEXT.search(c['reason']))

# ───────────────────────────── additions on top of the classifier ─────────────────────────────
# classify() reads downstream errors only when they carry a JSON body. A timeout, or an HTML 502/503
# from a load balancer, falls through to "Ambassador (self)". diagnose() names the real system there.

_CALL = r'(GET|POST|PUT|DELETE|PATCH) request for "(https?://[^/"]+)([^"?]*)[^"]*"'
HTTP_ERROR = re.compile(r'\b(\d{3}) ([^":\n]*?)\s*on ' + _CALL)
IO_ERROR = re.compile(r'I/O error on ' + _CALL + r':\s*([^\n;]*)')
# Ambassador exceptions that only wrap a failed or slow downstream call
WRAPPER = re.compile(r'^(CustomException: Something went wrong|ExternalCallException|InternalServerException|ServiceUnavailableException'
                     r'|BadGatewayException|GatewayTimeoutException|SocketTimeOutException|HttpServerErrorException|HttpClientErrorException'
                     r'|ResourceAccessException|UnprocessableEntityException)')
CORE_TEXT_CODES = [(IGNORE_TEXT, '1003'), (re.compile(r'user with given email id not found', re.I), '1003'),
                   (re.compile(r'temporarily blocked owing to multiple failed', re.I), '2163')]
LINE_KEYS = ('app', 'logger', 'message', 'exType', 'stack')


def diagnose(lines):
    lines = [{'ts': int(l.get('ts') or 0), **{k: l.get(k) or '' for k in LINE_KEYS}} for l in lines]
    c = classify(lines)
    if c['system'] == 'Ambassador (self)' and WRAPPER.match(c['reason']):
        for l in sorted(lines, key=lambda x: x['ts']):
            if not (l['app'].startswith('ambassador') and 'GenericRestClientServiceImpl' in l['logger']):
                continue
            first = l['stack'].split('\n')[0]
            if m := IO_ERROR.search(first):
                method, host, path, why = m.groups()
            elif m := HTTP_ERROR.search(first):
                status, phrase, method, host, path = m.groups()
                why = f"HTTP {status} {phrase}".strip()
            else:
                continue
            c.update(system=scrub(f"{host_name(host)} ({method} {re.sub(r'/[0-9]+', '/{id}', path)})"),
                     reason=scrub(why)[:200] or 'call failed')
            break
    elif c['system'] == 'UNKNOWN' and c['root_cause']:      # only Core's lines were logged
        c.update(system='Core (business)', reason=c['root_cause'],
                 code=next((code for rx, code in CORE_TEXT_CODES if rx.search(c['root_cause'])), None))
    return c

# ───────────────────────────── helpers ─────────────────────────────


class CoralogixError(Exception): pass
class CoralogixBadQuery(CoralogixError): pass
class CoralogixAuthError(CoralogixError): pass
class CoralogixRateLimited(CoralogixError): pass
class CoralogixUnavailable(CoralogixError): pass
class SlackError(Exception): pass
class ConfigError(Exception): pass


def log(msg):
    print(f"# {msg}", flush=True)


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def from_ns(ns):
    return datetime.fromtimestamp(int(ns) // 1_000_000 / 1000, timezone.utc)


def parse_time(s):
    t = datetime.fromisoformat(s.replace("Z", "+00:00"))
    return (t if t.tzinfo else t.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


# ───────────────────────────── Coralogix ─────────────────────────────


class Coralogix:
    def __init__(self, url, key, sleep=time.sleep):
        self.url, self.key, self.sleep = f"{url}/api/v1/dataprime/query", key, sleep
        self.truncated = False          # True if a 1-minute window still hit a limit

    def query(self, q, start, end):
        rows, cut = self._run(q, start, end)
        if not cut:
            return rows
        if end - start >= timedelta(minutes=2):
            mid = start + (end - start) / 2
            return self.query(q, start, mid) + self.query(q, mid, end)
        self.truncated = True
        log(f"WARNING results truncated for {iso(start)} - {iso(end)}")
        return rows

    def by_trace(self, template, items):
        """Run a per-trace query for items [{ts, traceId}], at most 25 traces per query."""
        out, items = defaultdict(list), sorted((i for i in items if i['traceId']), key=lambda i: i['ts'])
        for n in range(0, len(items), TRACES_PER_QUERY):
            part = items[n:n + TRACES_PER_QUERY]
            ids = " || ".join(f"$d.trace_id == '{t}'" for t in dict.fromkeys(i['traceId'] for i in part)
                              if re.fullmatch(r"[\w-]+", t))
            if not ids:
                continue
            for r in self.query(template.replace("{traces}", ids), from_ns(part[0]['ts']) - timedelta(minutes=1),
                                from_ns(part[-1]['ts']) + timedelta(minutes=2)):
                out[r.get('traceId')].append(r)
        return out

    def _run(self, q, start, end):
        body = {"query": q, "metadata": {"syntax": "QUERY_SYNTAX_DATAPRIME", "startDate": iso(start), "endDate": iso(end),
                                         "tier": "TIER_ARCHIVE", "limit": ROW_LIMIT}}
        for attempt in range(4):
            if attempt:
                wait = 20 * 2 ** (attempt - 1)              # 20s, 40s, 80s
                log(f"Coralogix {type(error).__name__} ({error}), retry in {wait}s")
                self.sleep(wait)
            try:
                r = requests.post(self.url, json=body, timeout=120, headers={
                    "Authorization": f"Bearer {self.key}", "User-Agent": "login-alerter/1.0"})
            except requests.RequestException as e:
                error = CoralogixUnavailable(type(e).__name__)
                continue
            if r.status_code == 200:
                return self._parse(r.text)
            if r.status_code == 400:
                raise CoralogixBadQuery(r.text[:500])       # DataPrime compile error: never retry
            if r.status_code in (401, 403):
                raise CoralogixAuthError(f"HTTP {r.status_code}")
            error = (CoralogixRateLimited if r.status_code == 429 else CoralogixUnavailable)(f"HTTP {r.status_code}")
        raise error

    @staticmethod
    def _parse(text):
        rows, cut, complete = [], False, False
        for line in text.splitlines():
            if not line.strip():
                continue
            o = json.loads(line)
            if "error" in o:
                raise CoralogixUnavailable(json.dumps(o["error"])[:300])
            if "result" in o:
                rows += [json.loads(x["userData"]) for x in o["result"].get("results", [])]
            elif "statistics" in o:
                complete = True
                cut |= any((s.get("limits", {}).get("scan") or {}).get("reached") is True
                           for s in (o["statistics"].get("storage") or {}).values() if isinstance(s, dict))
        if not complete and not rows:       # a real empty result always carries statistics
            raise CoralogixUnavailable("empty response")
        return rows, cut or len(rows) >= ROW_LIMIT

# ───────────────────────────── find the failures ─────────────────────────────


def make_row(ts, endpoint, status, trace, c):
    return {"ts": int(ts), "id": trace, "time_utc": iso(from_ns(ts)), "endpoint": scrub(endpoint), "reason": c['reason'], "status": str(status),
            "traceId": scrub(trace), "main_system": c['system'], "root_cause": c['root_cause']}


def collect(cx, start, end, seen=frozenset(), settle=None, ignore_codes=IGNORE_CODES_ENV):
    """Return (rows to alert, ids that need no further look, counters).

    settle: calls newer than this whose logs do not explain them yet are left for the next run,
    because their log lines may still be on the way. None = decide everything now (backfill)."""
    stats, rows, done = Counter(), [], set()

    def waiting(ts):
        return settle is not None and from_ns(ts) >= settle

    raw = list({(r['ts'], r.get('traceId'), r.get('uri')): r for r in cx.query(Q1, start, end)}.values())
    stats['q1_raw'] = len(raw)
    calls = [r for r in raw if LOGIN_URI.fullmatch(r.get('uri') or '')]
    stats['q1_in_scope'] = len(calls)
    for r in calls:
        r['id'] = r.get('traceId') or r.get('requestId') or str(r['ts'])
        r['traceId'] = r.get('traceId') or ''
    calls = [r for r in calls if r['id'] not in seen]
    lines = cx.by_trace(Q2, calls)
    for r in calls:
        c = diagnose(lines.get(r['traceId'], []))
        if is_ignored(c, ignore_codes):
            stats['ignored'] += 1
        elif c['system'] == 'UNKNOWN' and waiting(r['ts']):
            stats['waiting_for_logs'] += 1
            continue
        else:
            rows.append({**make_row(r['ts'], f"{r.get('method')} {r['uri']}", r['status'], r['traceId'], c), 'id': r['id']})
        done.add(r['id'])

    gateway_rows(cx, start, end, {r.get('traceId') for r in raw} | set(seen), waiting, ignore_codes, stats, rows, done)
    return sorted(rows, key=lambda r: r['ts']), done, stats


def gateway_rows(cx, start, end, known, waiting, ignore_codes, stats, rows, done):
    """Failures that only Armor logged. Many are not gateway failures: the call went to another endpoint, or
    Ambassador's access line never reached Coralogix. So look the trace up (Q4) before blaming the gateway."""
    found = []
    for r in cx.query(Q3, start, end):
        stats['q3_lines'] += 1
        m = ARMOR_LINE.search(r.get('message') or '')
        if not m:
            continue
        url, status, method = m.groups()
        path = re.sub(r'^https?://[^/]+', '', url).split('?')[0]
        if not ARMOR_PATH.match(path) or int(status) < 400 or status == '401' or status in GATEWAY_IGNORE_STATUS:
            continue
        if path == WEBFORM_LOGIN:
            continue
        stats['q3_in_scope'] += 1
        if not r.get('traceId') or r['traceId'] in known:
            continue
        # 502/503/504 = Armor could not get an answer from Ambassador: an outage, so alert without waiting.
        if waiting(r['ts']) and status not in ('502', '503', '504'):
            stats['waiting_for_logs'] += 1
            continue
        path = re.sub(r'(/user/id/)[^/]+', r'\1{userId}', re.sub(r'(/business/detail/)[^/]+', r'\1{businessId}', path))
        found.append({'ts': r['ts'], 'traceId': r['traceId'], 'endpoint': f"{method} {path}", 'status': status})

    lines = cx.by_trace(Q4, found) if found else {}
    for f in found:
        trace = lines.get(f['traceId'], [])
        access = [l for l in trace if l.get('logger') == 'jsonLogger' and l.get('uri') and str(l.get('status')) == f['status']]
        if any(l.get('app') == AMBASSADOR and LOGIN_URI.fullmatch(l['uri']) for l in access):
            continue                                        # just outside this window: Q1 reports it
        done.add(f['traceId'])
        if access:
            stats['gateway_other_endpoint'] += 1
            continue
        c = diagnose([l for l in trace if l.get('level') == 'ERROR'])
        if is_ignored(c, ignore_codes):
            stats['ignored'] += 1
            continue
        if c['system'] == 'UNKNOWN':
            if f['status'] == '400' and '/user/login' in f['endpoint']:
                stats['gateway_login_400_unexplained'] += 1  # cannot rule out a wrong password: do not alert
                continue
            c = {'system': 'Armor (gateway)', 'root_cause': '',
                 'reason': f"Armor returned {f['status']}" + (' - rate limited' if f['status'] == '429' else '')}
        stats['gateway_rows'] += 1
        rows.append(make_row(f['ts'], f['endpoint'], f['status'], f['traceId'], c))

# ───────────────────────────── output ─────────────────────────────


COLUMNS = ("time_utc", "endpoint", "reason", "status", "traceId", "main_system", "root_cause")


def to_tsv(rows, header=True):
    lines = ["\t".join(COLUMNS)] if header else []
    return "\n".join(lines + ["\t".join(r[c] for c in COLUMNS) for r in rows]) + "\n"


def group_rows(rows):
    groups = defaultdict(list)
    for r in rows:
        groups[(r['endpoint'], r['status'], r['main_system'], r['reason'])].append(r)
    return sorted(groups.items(), key=lambda g: (-len(g[1]), g[0]))


def _esc(s, limit=400):
    s = s if len(s) <= limit else s[:limit - 1] + "…"
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("`", "'")


def slack_message(rows, start, end, truncated=False, has_file=True, backfill=False):
    """Return (fallback text, blocks). Every text block stays within Slack's 3000 characters."""
    ist, n = timezone(timedelta(hours=5, minutes=30)), len(rows)
    title = f"Dashboard login flow: {n} failed call{'s' if n != 1 else ''}"
    window = (f"{start:%d %b %H:%M}–{end:%H:%M} UTC "
              f"({start.astimezone(ist):%H:%M}–{end.astimezone(ist):%H:%M} IST)")
    texts = [f":rotating_light: *{title}*\nWindow: {window}"
             + ("\n_Requested for a past time range. Not a live alert._" if backfill else "")
             + ("\n:warning: Coralogix cut the results short, so counts may be low." if truncated else "")]
    groups = group_rows(rows)
    for (endpoint, status, system, reason), g in groups[:MAX_SLACK_GROUPS]:
        roots = Counter(r['root_cause'] for r in g if r['root_cause'])
        root, seen_n = roots.most_common(1)[0] if roots else ('', 0)
        first, last = g[0]['time_utc'][11:19], g[-1]['time_utc'][11:19]
        text = (f"*{len(g)}×* `{_esc(endpoint)}` → *{status}*\n*System:* {_esc(system)}\n*Reason:* {_esc(reason)}"
                + (f"\n*Root cause:* {_esc(root)}" + (f" ({seen_n} of {len(g)})" if seen_n < len(g) else "")
                   if root and root != reason else "")
                + (f"\n*Time:* {first} UTC" if len(g) == 1 else f"\n*First / last:* {first} / {last} UTC")
                + "\n*Traces:* " + " ".join(f"`{r['traceId']}`" for r in g[:3] if r['traceId']))
        texts.append(text[:BLOCK_LIMIT])
    if len(groups) > MAX_SLACK_GROUPS:
        texts.append(f"... {len(groups) - MAX_SLACK_GROUPS} more" + (", see TSV" if has_file else " groups"))
    return title, [{"type": "section", "text": {"type": "mrkdwn", "text": t}} for t in texts]


def tsv_block(rows, limit_rows=20):
    """Up to 20 TSV rows as a code block, for webhooks (which cannot carry files)."""
    out, size = [], 0
    for line in to_tsv(rows).splitlines()[:limit_rows + 1]:
        line = _esc(line, 600)
        if size + len(line) > BLOCK_LIMIT - 100:
            break
        out.append(line)
        size += len(line) + 1
    left = len(rows) - (len(out) - 1)
    return "```" + "\n".join(out) + "```" + (f"\n... {left} more" if left > 0 else "")


class Slack:
    API = "https://slack.com/api/"

    def __init__(self, token="", channel="", webhook="", sleep=time.sleep):
        self.token, self.channel, self.webhook, self.sleep = token, channel, webhook, sleep
        self.bot = bool(token and channel)
        if not self.bot and not webhook:
            raise ConfigError("set SLACK_BOT_TOKEN + SLACK_CHANNEL_ID, or SLACK_WEBHOOK_URL")

    def _send(self, what, url, http="POST", **kw):
        # Errors never carry the URL: webhook and upload URLs are secrets.
        for _ in range(3):
            try:
                r = requests.request(http, url, timeout=60, **kw)
            except requests.RequestException as e:
                raise SlackError(f"{what}: {type(e).__name__}") from None
            if r.status_code != 429:
                break
            self.sleep(min(int(r.headers.get("Retry-After") or 5), 60))
        if r.status_code >= 300:
            raise SlackError(f"{what}: HTTP {r.status_code}")
        return r

    def _api(self, method, **kw):
        j = self._send(method, self.API + method, headers={"Authorization": f"Bearer {self.token}"}, **kw).json()
        if not j.get("ok"):
            raise SlackError(f"{method}: {j.get('error')}")
        return j

    def text(self, text, blocks=None, thread=None):
        payload = {"text": text, "unfurl_links": False, **({"blocks": blocks} if blocks else {})}
        if not self.bot:
            self._send("webhook", self.webhook, json=payload)
            return None
        return self._api("chat.postMessage", json={"channel": self.channel, **payload,
                                                   **({"thread_ts": thread} if thread else {})})["ts"]

    def file(self, name, data, comment, thread):
        j = self._api("files.getUploadURLExternal", http="GET", params={"filename": name, "length": len(data)})
        self._send("file upload", j["upload_url"], data=data, headers={"Content-Type": "application/octet-stream"})
        self._api("files.completeUploadExternal", json={
            "files": [{"id": j["file_id"], "title": name}], "channel_id": self.channel,
            "initial_comment": comment, **({"thread_ts": thread} if thread else {})})

    def alert(self, rows, start, end, truncated, backfill=False):
        text, blocks = slack_message(rows, start, end, truncated, self.bot, backfill)
        if not self.bot:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": tsv_block(rows)}})
            self.text(text, blocks)
            return
        ts = self.text(text, blocks)
        n = len(rows)
        try:
            self.file(f"login_failures_{start:%Y%m%dT%H%M}_{end:%H%M}Z.tsv", to_tsv(rows).encode(),
                      f"All {n} failed calls (TSV)" if n > 1 else "The failed call (TSV)", ts)
        except SlackError as e:         # the alert itself is out: keep the rows visible, do not alert twice
            log(f"WARNING TSV upload failed ({e}); posting rows in the thread instead")
            self.text(tsv_block(rows), thread=ts)

# ───────────────────────────── state ─────────────────────────────


def load_state(path):
    try:
        with open(path) as f:
            s = json.load(f)
        return {"traces": dict(s.get("traces", {})), "last_end": s.get("last_end"), "last_failure_post": s.get("last_failure_post", 0)}
    except FileNotFoundError:
        pass
    except (ValueError, AttributeError, TypeError):
        log("WARNING state file unreadable, starting fresh")
    return {"traces": {}, "last_end": None, "last_failure_post": 0}


def save_state(path, state, now):
    state["traces"] = {t: at for t, at in state["traces"].items() if now - at < STATE_TTL}
    tmp = f"{path}.tmp"
    with open(tmp, "w") as f:
        json.dump(state, f)
    os.replace(tmp, path)


def live_window(now, last_end):
    """End = now - lag. Start covers the lookback, and reaches further back if runs were missed."""
    end = (now - timedelta(minutes=LAG_MIN)).replace(second=0, microsecond=0)
    start = end - timedelta(minutes=LOOKBACK_MIN)
    if last_end:
        resume = datetime.fromtimestamp(last_end, timezone.utc) - timedelta(minutes=LOOKBACK_MIN - INTERVAL_MIN)
        start = max(min(start, resume), end - timedelta(minutes=max(MAX_CATCHUP_MIN, LOOKBACK_MIN)))
    # Undecided calls wait while the next two normal runs will still see them.
    return start, end, end - timedelta(minutes=LOOKBACK_MIN - 2 * INTERVAL_MIN)

# ───────────────────────────── main ─────────────────────────────


def run(args, now, cx, slack, state):
    backfill = bool(args.start)
    if backfill:
        start, end, settle = parse_time(args.start), parse_time(args.end), None
        if start >= end:
            raise ConfigError("--start must be before --end")
    else:
        start, end, settle = live_window(now, state["last_end"])
    seen = frozenset() if backfill or args.dry_run else frozenset(state["traces"])
    rows, done, stats = collect(cx, start, end, seen, settle)
    log(f"window {iso(start)} - {iso(end)} | new failures {len(rows)} | " + " ".join(f"{k}={v}" for k, v in stats.items()))

    if args.dry_run:
        print(to_tsv(rows), end="")
        return
    if rows and len(rows) < ALERT_MIN_COUNT:        # not recorded, so they can add up over the next runs
        log(f"below ALERT_MIN_COUNT={ALERT_MIN_COUNT}: nothing posted")
        done -= {r['id'] for r in rows}
    elif rows:
        slack.alert(rows, start, end, cx.truncated, backfill)
    state["traces"].update({t: state["traces"].get(t, int(now.timestamp())) for t in done})
    if not backfill:
        state["last_end"] = int(end.timestamp())
    save_state(STATE_FILE, state, now.timestamp())


def main(argv=None):
    p = argparse.ArgumentParser(description="Alert on failed calls in the Birdeye dashboard login flow.")
    p.add_argument("--dry-run", action="store_true", help="print the TSV; no Slack, no state")
    p.add_argument("--start", help="backfill window start, e.g. 2026-12-24T05:00:00Z")
    p.add_argument("--end", help="backfill window end")
    args = p.parse_args(argv)
    if bool(args.start) != bool(args.end):
        p.error("--start and --end go together")

    now, slack, lock = datetime.now(timezone.utc), None, None
    state = {"traces": {}, "last_end": None, "last_failure_post": 0}
    try:
        if not CX_KEY or not CX_URL:
            raise ConfigError("set CORALOGIX_API_KEY and CORALOGIX_API_BASE_URL")
        if not args.dry_run:
            slack = Slack(SLACK_BOT_TOKEN, SLACK_CHANNEL_ID, SLACK_WEBHOOK_URL)
            lock = open(f"{STATE_FILE}.lock", "w")
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                log("previous run still working, skipping this one")
                return 0
            state = load_state(STATE_FILE)
        run(args, now, Coralogix(CX_URL, CX_KEY), slack, state)
        return 0
    except Exception as e:
        name = type(e).__name__
        if isinstance(e, (CoralogixError, SlackError, ConfigError)):
            print(f"login-alerter failed: {name}: {e}", file=sys.stderr)
        else:
            traceback.print_exc()
        if slack and time.time() - (state["last_failure_post"] or 0) >= FAILURE_POST_EVERY:
            try:
                slack.text(f":warning: login-alerter failed: {name}")
                saved = load_state(STATE_FILE)      # keep this run's traces out, so the next run retries them
                saved["last_failure_post"] = int(time.time())
                save_state(STATE_FILE, saved, time.time())
            except Exception as e2:
                print(f"could not report the failure to Slack: {type(e2).__name__}", file=sys.stderr)
        return 1
    finally:
        if lock:
            lock.close()


if __name__ == "__main__":
    sys.exit(main())
