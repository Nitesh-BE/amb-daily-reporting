#!/usr/bin/env python3
"""login-alerter: posts a Slack alert when calls in the Birdeye dashboard login flow fail.

Runs every 5 minutes. Reads Coralogix (fixed DataPrime queries), derives the reason with regexes,
posts new failures to Slack. No new failures = no message. No AI at runtime.

  python alert.py                       live run: one Slack alert per problem, updates in its thread
  python alert.py --last 60             check now: post everything that failed in the last 60 minutes
  python alert.py --start 2026-12-24T05:00:00Z --end 2026-12-24T06:00:00Z      check a past range
  add --dry-run to any of these         print the TSV only: no Slack, no state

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
IGNORE_MESSAGES = {m.lower() for m in _set("IGNORE_MESSAGES", "")}   # exact log messages to mute, e.g. "Invalid password"
GATEWAY_IGNORE_STATUS = _set("GATEWAY_IGNORE_STATUS", "429")  # gateway rate limiting is noise

ROW_LIMIT = 5000
TRACES_PER_QUERY = 25
STATE_TTL = 2 * 3600
FAILURE_POST_EVERY = 30 * 60
QUIET_AFTER = 30 * 60           # no new failures for this long = the alert is marked as quiet
REMIND_EVERY = 60 * 60          # while a problem continues, remind the channel this often
MAX_PROBLEMS_SHOWN = 5          # in an on-demand check; the TSV always has everything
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
      # leave out what is never alerted: 9 of 10 lines, same failures found
      "| block " + " || ".join(f"$d.message:string.contains('[Status :: {s} ]')" for s in sorted({"200", "401"} | GATEWAY_IGNORE_STATUS)) + " "
      "| choose $m.timestamp as ts, $l.applicationname as app, $d.trace_id as traceId, $d.message:string as message")

# Q4 checks what really happened to a call that only Armor seems to have logged (see gateway_rows).
Q4 = ("source logs | filter $l.applicationname.startsWith('ambassador') || $l.applicationname.startsWith('corebusiness') "
      "| filter {traces} | filter $d.logger_name == 'jsonLogger' || $d.level:string == 'ERROR' "
      "| choose $m.timestamp as ts, $l.applicationname as app, $d.trace_id as traceId, $d.logger_name as logger, "
      "$d.level:string as level, $d.uri as uri, $d.http_status as status, "
      "$d.message:string as message, $d.exception_type as exType, $d.stack_trace as stack")

# Dashboard calls per minute, to describe failures that nothing was logged about (see traffic_note).
TRAFFIC = ("source logs | filter $l.applicationname == 'armor-internal-v2-service-java-backend' "
           "&& $d.message:string.startsWith('[G.Filter] * Resp.') | groupby $m.timestamp / 1m as minute aggregate count() as n")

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

# ───────────────────────────── the cause, word for word from the logs ─────────────────────────────
# No list of known errors. The message of the deepest error that was logged is copied as it is.

EXCEPTION = re.compile(r'^(?:Caused by: )?((?:[\w$]+\.)+[\w$]+)(?::\s*(.*))?$')
CORE_MESSAGE = re.compile(r'^\w+ occured : ?(.*?)(?: with code :.*)?$', re.S)


def deepest_error(stack):
    """(exception class, its message, message of the outer error) from a stack trace, or None."""
    def parse(line):
        m = EXCEPTION.match(line.split('\tat ')[0].strip())
        return m and (m[1], (m[2] or '').strip())
    lines = stack.split('\n')
    outer = parse(lines[0])
    for line in reversed([x for x in lines[1:] if x.startswith('Caused by:')]):
        if found := parse(line):
            return found[0], found[1] or found[0].split('.')[-1], outer[1] if outer and outer[1] != found[1] else ''
    return outer and (outer[0], outer[1] or outer[0].split('.')[-1], '')


def find_cause(lines):
    """Where the call broke, from the inside out: Core's own error, then the call Ambassador made to another service,
    then Ambassador's own error. weak = a wrapper that says nothing; a better line may still arrive."""
    lines = sorted(({'ts': int(l.get('ts') or 0), **{k: l.get(k) or '' for k in LINE_KEYS}} for l in lines), key=lambda l: l['ts'])

    def cause(line, service, text, error='', outer='', weak=False):
        return {'service': scrub(service), 'text': scrub(text)[:600], 'error': scrub(error), 'outer': scrub(outer)[:600],
                'logger': line['logger'].split('.')[-1], 'weak': weak}

    for l in lines:
        if l['app'].startswith('corebusiness') and 'APIExceptionHandler' in l['logger']:
            if found := deepest_error(l['stack']):
                return cause(l, 'Core', found[1], found[0], found[2])
            m = CORE_MESSAGE.match(l['message'].strip())
            if m and m[1].strip() not in ('', '{}'):
                return cause(l, 'Core', m[1].strip())
    weak = None
    for l in lines:
        if l['app'].startswith('ambassador') and 'GenericRestClientServiceImpl' in l['logger'] and l['stack']:
            first, service = l['stack'].split('\n')[0], lambda host: host_name(host).split(' (')[0]
            if m := REST.search(l['stack']):
                try:
                    message = json.loads(m[5]).get('message')
                except (ValueError, AttributeError):
                    message = None
                if message:
                    return cause(l, service(m[3]), str(message))
                weak = weak or cause(l, service(m[3]), f"HTTP {m[1]} without an error message", weak=True)
            elif m := IO_ERROR.search(first):
                return cause(l, service(m[2]), m[4] or 'I/O error')
            elif m := HTTP_ERROR.search(first):
                return cause(l, service(m[4]), f"{m[1]} {m[2]}".strip())
    if weak:
        return weak
    own = [l for l in lines if l['app'].startswith('ambassador') and l['stack']]
    for l in sorted(own, key=lambda l: 'AmbassadorExceptionHandler' not in l['logger']):
        if found := deepest_error(l['stack']):
            return cause(l, 'Ambassador', found[1], found[0], weak=bool(WRAPPER.match(f"{found[0].split('.')[-1]}: {found[1]}")))
    return None


NOTHING_LOGGED = {'text': '', 'error': '', 'outer': '', 'logger': '', 'weak': True}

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
        cause = find_cause(lines.get(r['traceId'], [])) or {'service': 'Ambassador', **NOTHING_LOGGED}
        if is_ignored(c, ignore_codes) or cause['text'].lower() in IGNORE_MESSAGES:
            stats['ignored'] += 1
        elif cause['weak'] and waiting(r['ts']):
            stats['waiting_for_logs'] += 1
            continue
        else:
            rows.append({**make_row(r['ts'], f"{r.get('method')} {r['uri']}", r['status'], r['traceId'], c), 'id': r['id'], 'cause': cause})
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
        errors = [l for l in trace if l.get('level') == 'ERROR']
        c, cause = diagnose(errors), find_cause(errors) or {'service': 'Armor', **NOTHING_LOGGED}
        if is_ignored(c, ignore_codes) or cause['text'].lower() in IGNORE_MESSAGES:
            stats['ignored'] += 1
            continue
        if c['system'] == 'UNKNOWN':
            if f['status'] == '400' and '/user/login' in f['endpoint']:
                stats['gateway_login_400_unexplained'] += 1  # cannot rule out a wrong password: do not alert
                continue
            c = {'system': 'Armor (gateway)', 'root_cause': '',
                 'reason': f"No error logged. Armor returned {f['status']}" + (' - rate limited' if f['status'] == '429' else '')}
        stats['gateway_rows'] += 1
        rows.append({**make_row(f['ts'], f['endpoint'], f['status'], f['traceId'], c), 'cause': cause})

# ───────────────────────────── problems: calls that failed for the same reason ─────────────────────────────
# One problem = one Slack alert. Open problems live in the state file, so later runs update that alert.


def _key(service, text):
    return f"{service}|{re.sub(r'[0-9]+', '#', text)}"


def sort_into_problems(rows, open_problems=(), now=0):
    """Add each row to the open problem with the same cause, or start a new one. Returns [(problem, its new rows)]."""
    problems, new = list(open_problems), defaultdict(list)
    for r in sorted(rows, key=lambda r: (not r['cause'].get('outer'), r['ts'])):    # full causes first
        c = r['cause']
        key, outer = _key(c['service'], c['text']), c.get('outer') and _key(c['service'], c['outer'])
        p = next((p for p in problems if p['key'] == key), None)
        if not p and outer and (p := next((p for p in problems if p['key'] == outer), None)):
            p.update(key=key, text=c['text'], error=c['error'], logger=c['logger'], outer_only=p['total'], outer_text=c['outer'])
        if not p:       # only the outer error was logged: join the problem that starts with the same error
            same = [p for p in problems if key in p['outer_keys']]
            if len(same) == 1:
                p = same[0]
                p['outer_only'] += 1
        if not p:
            p = {'key': key, 'service': c['service'], 'text': c['text'], 'error': c['error'], 'logger': c['logger'], 'outer_keys': [],
                 'outer_only': 0, 'outer_text': '', 'counts': {}, 'total': 0, 'first': r['ts'], 'last': r['ts'], 'trace': r['traceId'],
                 'note': '', 'slack_ts': None, 'seen': now, 'notified': now}
            problems.append(p)
        if outer and outer not in p['outer_keys']:
            p['outer_keys'].append(outer)
            p['outer_text'] = c['outer']
        path = re.sub(r'/resources/v[12]/', '/ambassador/', r['endpoint'])
        p['counts'][f"{r['status']}|{path}"] = p['counts'].get(f"{r['status']}|{path}", 0) + 1
        p['total'] += 1
        p['first'], p['last'] = min(p['first'], r['ts']), max(p['last'], r['ts'])
        new[id(p)].append(r)
    return sorted(((p, sorted(new[id(p)], key=lambda r: r['ts'])) for p in problems if id(p) in new), key=lambda x: -len(x[1]))


def traffic_note(cx, p):
    """For calls nothing was logged about: was dashboard traffic unusual when they failed?"""
    first, last = from_ns(p['first']).replace(second=0, microsecond=0), from_ns(p['last'])
    counts = {from_ns(r['minute']): int(r['n']) for r in cx.query(TRAFFIC, first - timedelta(minutes=12), last + timedelta(minutes=1))}
    before = sorted(n for t, n in counts.items() if t < first)
    during = max((n for t, n in counts.items() if t >= first), default=0)
    if len(before) < 5 or not during:
        return ''
    usual = before[len(before) // 2]
    about = lambda n: f"{round(n, -1 if n < 1000 else -2):,}"
    return (f"Dashboard traffic jumped from about {about(usual)} to {about(during)} calls a minute." if during >= 2 * usual
            else f"Dashboard traffic was normal, about {about(during)} calls a minute.")

# ───────────────────────────── output ─────────────────────────────


COLUMNS = ("time_utc", "endpoint", "reason", "status", "traceId", "main_system", "root_cause")
IST = timezone(timedelta(hours=5, minutes=30))
NAMES = [("/user/login-details", "Login"), ("/user/login/external", "Login (SSO)"), ("/user/login", "Login (password)"),
         ("/user/id/", "User details"), ("/business/detail/", "Business details")]
RED, GREY = "#D92D20", "#98A2B3"


def to_tsv(rows, header=True):
    lines = ["\t".join(COLUMNS)] if header else []
    return "\n".join(lines + ["\t".join(r[c] for c in COLUMNS) for r in rows]) + "\n"


def _esc(s, limit=400):
    s = s if len(s) <= limit else s[:limit - 1] + "…"
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("`", "'")


def calls(n):
    return f"{n:,} login-flow call{'s' if n != 1 else ''}"


def ist_range(first, last, now=None):
    a, b, today = from_ns(first).astimezone(IST), from_ns(last).astimezone(IST), (now or datetime.now(timezone.utc)).astimezone(IST).date()
    if a.date() != b.date():
        return f"{a:%d %b %H:%M} – {b:%d %b %H:%M} IST"
    day = "" if a.date() == today else f"{a:%d %b} "
    return f"{day}{a:%H:%M} IST" if f"{a:%H:%M}" == f"{b:%H:%M}" else f"{day}{a:%H:%M}–{b:%H:%M} IST"


def headline(p):
    return f"{p['service']}: {p['text']}" if p['text'] else "No error logged for these calls"


def problem_attachment(p, badge="", color=RED, now=None):
    """The alert for one problem: cause, how many and when, then failed calls by status code and endpoint."""
    statuses = defaultdict(list)
    for k, n in p['counts'].items():
        status, endpoint = k.split("|", 1)
        statuses[status].append((n, endpoint))
    statuses = sorted(statuses.items(), key=lambda s: -sum(n for n, _ in s[1]))
    if p['text']:
        source = ", ".join(x for x in (p['error'] and f"`{_esc(p['error'])}`", p['logger'] and f"logged by `{_esc(p['logger'])}`") if x)
    else:
        codes = " and ".join(sorted(s for s, _ in statuses))
        source = (f"Ambassador returned {codes} but logged no error." if p['service'] == 'Ambassador' else
                  f"Armor returned {codes}. Ambassador logged no response or error for them.") + (f" {p['note']}" if p['note'] else "")
    text = lambda t: {"type": "section", "text": {"type": "mrkdwn", "text": t[:BLOCK_LIMIT]}}
    head = headline(p)
    blocks = ([text(badge)] if badge else []) + [
        {"type": "header", "text": {"type": "plain_text", "text": head if len(head) <= 150 else head[:149] + "…", "emoji": False}},
        text((f"{_esc(head, 1000)}\n" if len(head) > 150 else "") + (f"{source[:1].upper()}{source[1:]}\n" if source else "")
             + f"*{calls(p['total'])} failed*, {ist_range(p['first'], p['last'], now)}")]
    for status, items in statuses[:5]:
        n = sum(n for n, _ in items)
        lines = [f"*Status {status}: {n:,} call{'s' if n != 1 else ''}*"]
        for n, endpoint in sorted(items, key=lambda i: (-i[0], i[1])):
            name = next((name for part, name in NAMES if part in endpoint), "")
            lines.append(f"*{n:,}*  {name}\n`{_esc(endpoint)}`")
        blocks.append(text("\n".join(lines)))
    foot = []
    if p['outer_only'] and p['outer_only'] < p['total']:
        foot.append(f"For {p['outer_only']} of {p['total']} calls, only the outer error had reached Coralogix: {_esc(p['outer_text'], 200)}")
    if p['trace']:
        foot.append(f"Example trace: `{p['trace']}`")
    if foot:
        blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": "\n".join(foot)[:BLOCK_LIMIT]}]})
    return {"color": color, "fallback": f"{head} ({calls(p['total'])} failed)", "blocks": blocks}


def tsv_block(rows, limit_rows=20):
    """Up to 20 TSV rows as a code block, for when a file cannot be attached."""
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

    def post(self, text="", attachments=None, thread=None, broadcast=False):
        payload = {"unfurl_links": False, **({"text": text} if text else {}), **({"attachments": attachments} if attachments else {})}
        if not self.bot:
            self._send("webhook", self.webhook, json=payload)
            return None
        return self._api("chat.postMessage", json={"channel": self.channel, **payload, **({"thread_ts": thread} if thread else {}),
                                                   **({"reply_broadcast": True} if broadcast else {})})["ts"]

    def edit(self, ts, attachments):
        """False if the message is gone (someone deleted it)."""
        try:
            self._api("chat.update", json={"channel": self.channel, "ts": ts, "attachments": attachments})
        except SlackError as e:
            if "message_not_found" in str(e):
                return False
            raise
        return True

    def tsv(self, rows, comment, thread):
        """The rows as a TSV file. The alert itself is already out, so a failed upload falls back to text and never fails the run."""
        if not self.bot:
            return self.post(f"{comment}\n{tsv_block(rows)}")
        a, b = from_ns(rows[0]['ts']).astimezone(IST), from_ns(rows[-1]['ts']).astimezone(IST)
        name, data = f"login_failures_{a:%Y%m%d_%H%M}-{b:%H%M}_IST.tsv", to_tsv(rows).encode()
        try:
            j = self._api("files.getUploadURLExternal", http="GET", params={"filename": name, "length": len(data)})
            self._send("file upload", j["upload_url"], data=data, headers={"Content-Type": "application/octet-stream"})
            self._api("files.completeUploadExternal", json={"files": [{"id": j["file_id"], "title": name}], "channel_id": self.channel,
                                                            "initial_comment": comment, "thread_ts": thread})
        except SlackError as e:
            log(f"WARNING TSV upload failed ({e}); posting rows as text instead")
            try:
                self.post(f"{comment}\n{tsv_block(rows)}", thread=thread)
            except SlackError as e2:
                log(f"WARNING rows not posted ({e2})")

# ───────────────────────────── state ─────────────────────────────


def empty_state():
    return {"traces": {}, "problems": [], "last_end": None, "last_failure_post": 0}


def load_state(path):
    try:
        with open(path) as f:
            s = json.load(f)
        return {"traces": dict(s.get("traces", {})), "problems": list(s.get("problems", [])), "last_end": s.get("last_end"),
                "last_failure_post": s.get("last_failure_post", 0)}
    except FileNotFoundError:
        pass
    except (ValueError, AttributeError, TypeError):
        log("WARNING state file unreadable, starting fresh")
    return empty_state()


def save_state(path, state, now):
    state["traces"] = {t: at for t, at in state["traces"].items() if now - at < STATE_TTL}
    tmp = f"{path}.tmp"
    with open(tmp, "w") as f:
        json.dump(state, f)
    os.replace(tmp, path)


def live_window(now, last_end, since=0):
    """End = now - lag. Start covers the lookback, and reaches further back if runs were missed.
    since: when alerts were switched on; nothing older is alerted."""
    end = (now - timedelta(minutes=LAG_MIN)).replace(second=0, microsecond=0)
    start = end - timedelta(minutes=LOOKBACK_MIN)
    if last_end:
        resume = datetime.fromtimestamp(last_end, timezone.utc) - timedelta(minutes=LOOKBACK_MIN - INTERVAL_MIN)
        start = max(min(start, resume), end - timedelta(minutes=max(MAX_CATCHUP_MIN, LOOKBACK_MIN)))
    # Undecided calls wait while the next two normal runs will still see them.
    return max(start, datetime.fromtimestamp(since, timezone.utc)), end, end - timedelta(minutes=LOOKBACK_MIN - 2 * INTERVAL_MIN)

# ───────────────────────────── main ─────────────────────────────


def summary_log(start, end, rows, stats):
    log(f"window {iso(start)} - {iso(end)} | new failures {len(rows)} | " + " ".join(f"{k}={v}" for k, v in stats.items()))


def alert_problem(slack, p, rows, now, cx):
    """New problem: a message in the channel. Known problem: update that message and reply in its thread."""
    if not p['text'] and p['service'] != 'Ambassador' and not p['note']:
        p['note'] = traffic_note(cx, p)
    live = [problem_attachment(p, ":red_circle: *Failing now*", RED)]
    if p['slack_ts'] and slack.edit(p['slack_ts'], live):
        slack.tsv(rows, f"{len(rows)} more failed, {p['total']} in total", p['slack_ts'])
        if now - p['notified'] >= REMIND_EVERY:
            hours = round((now - p['opened']) / 3600)
            slack.post(f":red_circle: *Still failing after {hours} hour{'s' if hours != 1 else ''}:* {_esc(headline(p))}\n"
                       f"{calls(p['total'])} failed so far.", thread=p['slack_ts'], broadcast=True)
            p['notified'] = now
    else:
        p['slack_ts'] = slack.post(attachments=live)
        p['opened'] = p['notified'] = now
        slack.tsv(rows, f"First {len(rows)} failed calls" if len(rows) > 1 else "First failed call", p['slack_ts'])
    p['seen'] = now


def run_live(slack, cx, state, now, since=0):
    ts = int(now.timestamp())
    start, end, settle = live_window(now, state["last_end"], since)
    if start >= end:
        return log("alerts were just switched on: nothing to check yet")
    rows, done, stats = collect(cx, start, end, frozenset(state["traces"]), settle)
    summary_log(start, end, rows, stats)
    if cx.truncated:
        log("WARNING Coralogix cut the results short, so counts may be low")

    def save(ids):
        state["traces"].update({t: state["traces"].get(t, ts) for t in ids})
        save_state(STATE_FILE, state, ts)

    saved = json.dumps(state["problems"])           # untouched copy: a problem only counts as told once Slack has it
    batches = sort_into_problems(rows, json.loads(saved), ts)
    held = set()
    for p, new in batches:
        if not p['slack_ts'] and len(new) < ALERT_MIN_COUNT:        # not recorded, so they can add up over the next runs
            log(f"below ALERT_MIN_COUNT={ALERT_MIN_COUNT}: nothing posted")
            held |= {r['id'] for r in new}
            continue
        old_ts = p['slack_ts']
        alert_problem(slack, p, new, ts, cx)
        if slack.bot:
            state["problems"] = [q for q in state["problems"] if not old_ts or q['slack_ts'] != old_ts] + [p]
        save({r['id'] for r in new})
    for p in list(state["problems"]):
        if ts - p['seen'] >= QUIET_AFTER:
            last = from_ns(p['last']).astimezone(IST)
            badge = f":white_circle: *No new failures since {last:%H:%M} IST*"
            if slack.edit(p['slack_ts'], [problem_attachment(p, badge, GREY)]):
                slack.post(f"No new failures for {QUIET_AFTER // 60} minutes. {calls(p['total'])} failed in total.", thread=p['slack_ts'])
            state["problems"].remove(p)
            save(())
    state["last_end"] = int(end.timestamp())
    save(done - held)


def run_check(slack, cx, start, end, label, requester=""):
    """On demand: everything that failed in a time range, whether or not it was alerted before. Uses no state."""
    rows, _, stats = collect(cx, start, end)
    summary_log(start, end, rows, stats)
    if not slack:
        return print(to_tsv(rows), end="")
    title = (f"*Login flow check: {label}* ({ist_range(start.timestamp() * 1e9, end.timestamp() * 1e9)})"
             + (f", requested by <@{requester}>" if requester else ""))
    late = "\n_Logs arrive late, so the last 10 minutes may be incomplete._" if datetime.now(timezone.utc) - end < timedelta(minutes=10) else ""
    if cx.truncated:
        late += "\n:warning: Coralogix cut the results short, so counts may be low."
    if not rows:
        return slack.post(f":white_check_mark: {title}\nNo login failures found.{late}")
    batches = sort_into_problems(rows)
    for p, _ in batches[:MAX_PROBLEMS_SHOWN]:
        if not p['text'] and p['service'] != 'Ambassador':
            p['note'] = traffic_note(cx, p)
    more = f"\n... {len(batches) - MAX_PROBLEMS_SHOWN} more causes, see TSV" if len(batches) > MAX_PROBLEMS_SHOWN else ""
    causes = f"{len(batches)} different causes" if len(batches) > 1 else "1 cause"
    ts = slack.post(f":mag: {title}\n*{calls(len(rows))} failed*, {causes}{more}{late}",
                    [problem_attachment(p, now=end) for p, _ in batches[:MAX_PROBLEMS_SHOWN]])
    slack.tsv(rows, f"All {len(rows)} failed calls" if len(rows) > 1 else "The failed call", ts)


def range_label(minutes):
    if minutes % 60:
        return f"last {minutes} minutes"
    return "last hour" if minutes == 60 else f"last {minutes // 60} hours"


def main(argv=None):
    ap = argparse.ArgumentParser(description="Alert on failed calls in the Birdeye dashboard login flow.")
    ap.add_argument("--dry-run", action="store_true", help="print the TSV; no Slack, no state")
    ap.add_argument("--last", type=int, metavar="MIN", help="check now: everything that failed in the last MIN minutes")
    ap.add_argument("--start", help="check a past range: start, e.g. 2026-12-24T05:00:00Z")
    ap.add_argument("--end", help="check a past range: end")
    ap.add_argument("--requester", default="", help="Slack user id to name in a check")
    ap.add_argument("--since", type=int, default=0, help="live run: ignore failures before this epoch time")
    args = ap.parse_args(argv)
    if bool(args.start) != bool(args.end):
        ap.error("--start and --end go together")
    if args.last is not None and not 1 <= args.last <= 24 * 60:
        ap.error("--last must be between 1 and 1440 minutes")

    now, slack, lock, check = datetime.now(timezone.utc), None, None, bool(args.last or args.start)
    state = empty_state()
    try:
        if not CX_KEY or not CX_URL:
            raise ConfigError("set CORALOGIX_API_KEY and CORALOGIX_API_BASE_URL")
        cx = Coralogix(CX_URL, CX_KEY)
        if not args.dry_run:
            slack = Slack(SLACK_BOT_TOKEN, SLACK_CHANNEL_ID, SLACK_WEBHOOK_URL)
        if check:
            start, end = (parse_time(args.start), parse_time(args.end)) if args.start else (now - timedelta(minutes=args.last), now)
            if start >= end:
                raise ConfigError("--start must be before --end")
            requester = args.requester if re.fullmatch(r"[UW][A-Z0-9]{5,}", args.requester) else ""
            run_check(slack, cx, start, end, "past time range" if args.start else range_label(args.last), requester)
            return 0
        if args.dry_run:
            start, end, settle = live_window(now, None)
            rows, _, stats = collect(cx, start, end, settle=settle)
            summary_log(start, end, rows, stats)
            print(to_tsv(rows), end="")
            return 0
        lock = open(f"{STATE_FILE}.lock", "w")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            log("previous run still working, skipping this one")
            return 0
        state = load_state(STATE_FILE)
        run_live(slack, cx, state, now, args.since)
        return 0
    except Exception as e:
        name = type(e).__name__
        if isinstance(e, (CoralogixError, SlackError, ConfigError)):
            print(f"login-alerter failed: {name}: {e}", file=sys.stderr)
        else:
            traceback.print_exc()
        if slack and (check or time.time() - (state["last_failure_post"] or 0) >= FAILURE_POST_EVERY):
            try:
                slack.post(f":warning: login-alerter failed: {name}")
                if not check:
                    saved = load_state(STATE_FILE)      # what Slack did not get stays out, so the next run retries it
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
