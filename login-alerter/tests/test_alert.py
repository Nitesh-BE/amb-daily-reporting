"""Offline tests (no network). Run: python -m unittest discover -s tests"""
import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import alert  # noqa: E402

ROWS = json.load(open(os.path.join(HERE, "fixtures", "q2_rows.json")))
CORE_DB = "java.sql.SQLNonTransientConnectionException: Too many connections"
T0 = datetime(2026, 12, 24, 5, 0, tzinfo=timezone.utc)
DETAIL, LOGIN = "/ambassador/business/detail/{businessId}", "/ambassador/user/login-details"


def ns(minutes):
    return int((T0 + timedelta(minutes=minutes)).timestamp()) * 10**9


def q1(trace, minutes=1, uri=DETAIL, status=500, method="GET"):
    return {"ts": ns(minutes), "method": method, "uri": uri, "status": status, "ms": 5, "requestId": "R", "traceId": trace}


def q2(name, trace):
    return [{**r, "traceId": trace, "level": "ERROR"} for r in ROWS[name]]


def armor(trace, path, status, minutes=1, method="GET"):
    return {"ts": ns(minutes), "app": "armor-internal-v2-service-java-backend", "traceId": trace,
            "message": f"[G.Filter] * Resp. <5 sec * [R.Id :: x ] R.URI :: http://armor{path}?q=1 [Status :: {status} ] type :: {method}  Headers :: [secret]"}


def access(trace, uri, status, app=alert.AMBASSADOR):
    return {"ts": ns(1), "app": app, "traceId": trace, "logger": "jsonLogger", "level": "INFO", "uri": uri, "status": status}


class FakeCoralogix:
    truncated = False
    by_trace = alert.Coralogix.by_trace

    def __init__(self, q1=(), q2=(), q3=(), q4=()):
        self.data, self.calls = {"q1": q1, "q2": q2, "q3": q3, "q4": q4}, []

    def query(self, q, start, end):
        name = "q1" if q == alert.Q1 else "q3" if q == alert.Q3 else "traffic" if q == alert.TRAFFIC else "q4" if "startsWith('ambassador')" in q else "q2"
        self.calls.append(name)
        return [dict(r) for r in self.data.get(name, ()) if name in ("q1", "q3", "traffic") or f"'{r['traceId']}'" in q]


def collect(cx, **kw):
    return alert.collect(cx, T0, T0 + timedelta(minutes=30), **kw)


class Classify(unittest.TestCase):
    def check(self, name, system, reason, root="", code=None, ignored=False, fn=alert.diagnose):
        c = fn(ROWS[name])
        self.assertEqual((c["system"], c["code"]), (system, code))
        self.assertTrue(c["reason"].startswith(reason), c["reason"])
        self.assertTrue(c["root_cause"].startswith(root) if root else c["root_cause"] == "", c["root_cause"])
        self.assertEqual(alert.is_ignored(c, {"1003"}), ignored)

    def test_reference_cases(self):
        for fn in (alert.classify, alert.diagnose):
            with self.subTest(fn.__name__):
                self.check("business_detail_db_down", "Core (business) (POST /v1/business/detail/{id})",
                           "code 500: Could not open JPA EntityManager for transaction", CORE_DB, "500", fn=fn)
                self.check("business_detail_no_core_line", "Core (business) (POST /v1/business/detail/{id})",
                           "code 500: Could not open JPA EntityManager for transaction", "", "500", fn=fn)
                self.check("user_id_db_down", "Core (business) (GET /v1/reseller/view)", "code 500: " + CORE_DB, CORE_DB, "500", fn=fn)
                self.check("user_id_undefined", "Ambassador (self)", "MethodArgumentTypeMismatchException: ", fn=fn)

    def test_wrong_credentials_are_ignored(self):
        login = "Core (business) (POST /user/dashboard/login)"
        self.check("wrong_password", login, "code 1003:", "BusinessException occured", "1003", ignored=True)
        self.check("unknown_email", login, "code 1003:", "BusinessException occured", "1003", ignored=True)

    def test_account_lock_is_ignored_only_when_configured(self):
        c = alert.diagnose(ROWS["account_locked"])
        self.assertEqual(c["code"], "2163")
        self.assertFalse(alert.is_ignored(c, {"1003"}))
        self.assertTrue(alert.is_ignored(c, {"1003", "2163"}))

    def test_downstream_without_json_body_is_not_blamed_on_ambassador(self):
        self.assertEqual(alert.classify(ROWS["core_html_503"])["system"], "Ambassador (self)")
        self.check("core_html_503", "Core (business) (POST /user/dashboard/login)", "HTTP 503 Service Temporarily Unavailable")
        self.check("core_timeout_sso", "Core (business) (POST /user/dashboard/sso/login)", "Read timed out", "java.sql.SQLTransientConnectionException")
        self.check("bizapps_timeout", "Bizapps (GET /operations/billing/getbillinginfo)", "Read timed out")

    def test_only_core_lines(self):
        core = lambda n: [r for r in ROWS[n] if r["app"].startswith("corebusiness")]
        self.assertTrue(alert.is_ignored(alert.diagnose(core("wrong_password")), {"1003"}))
        self.assertEqual(alert.diagnose(core("account_locked"))["code"], "2163")
        self.assertEqual(alert.diagnose(core("business_detail_db_down"))["system"], "Core (business)")

    def test_no_lines_and_null_fields(self):
        self.assertEqual(alert.diagnose([])["system"], "UNKNOWN")
        alert.diagnose([{"ts": 1, "app": "ambassador", "logger": None, "message": None, "exType": None, "stack": None}])

    def test_scrub(self):
        self.assertEqual(alert.scrub("a.b@c.com\t12345678-1234-1234-1234-123456789abc\n"), "<email> <uuid>")


class Collect(unittest.TestCase):
    def test_path_filter_ignore_and_state(self):
        cx = FakeCoralogix(q1=[q1("t1"), q1("t2", uri="/ambassador/user/id/{userId}/logout"), q1("t3", uri=LOGIN, status=400), q1("t4")],
                           q2=q2("business_detail_db_down", "t1") + q2("wrong_password", "t3") + q2("business_detail_db_down", "t4"))
        rows, done, stats = collect(cx, seen={"t4"})
        self.assertEqual([r["traceId"] for r in rows], ["t1"])
        self.assertEqual(done, {"t1", "t3"})
        self.assertEqual((stats["q1_raw"], stats["q1_in_scope"], stats["ignored"]), (4, 3, 1))

    def test_unexplained_call_waits_for_its_logs_then_alerts(self):
        cx = FakeCoralogix(q1=[q1("t1", minutes=20)])
        rows, done, stats = collect(cx, settle=T0 + timedelta(minutes=10))
        self.assertEqual((rows, done, stats["waiting_for_logs"]), ([], set(), 1))
        rows, done, _ = collect(cx, settle=T0 + timedelta(minutes=25))
        self.assertEqual((rows[0]["main_system"], done), ("UNKNOWN", {"t1"}))

    def test_gateway_rows(self):
        cx = FakeCoralogix(
            q1=[q1("known", uri="/ambassador/user/id/{userId}/logout")],
            q3=[armor("known", "/resources/v1/user/id/7", 500), armor("rate", "/resources/v2/user/login", 429),
                armor("auth", "/resources/v1/user/id/7", 401), armor("out", "/resources/v1/user/id/7/logout", 500),
                armor("webform", "/resources/v1/user/login", 502), armor("other", "/resources/v1/user/id/7", 404),
                armor("late", "/resources/v1/business/detail/7", 500),
                armor("core", "/resources/v1/business/detail/7", 500), armor("pw", "/resources/v2/user/login-details", 400),
                armor("mystery", "/resources/v2/user/login-details", 400), armor("gw", "/resources/v1/user/id/7", 503)],
            q4=[access("other", "/**", 404, app="ambassador-ext-v2-service-java-backend"), access("late", DETAIL, 500),
                access("core", "/ambassador/listing/customized/feature", 200)]
            + [r for r in q2("business_detail_db_down", "core") + q2("wrong_password", "pw") if r["app"].startswith("core")])
        rows, done, stats = collect(cx)
        self.assertEqual({r["traceId"]: (r["endpoint"], r["main_system"], r["reason"]) for r in rows}, {
            "core": ("GET /resources/v1/business/detail/{businessId}", "Core (business)", CORE_DB),
            "gw": ("GET /resources/v1/user/id/{userId}", "Armor (gateway)", "No error logged. Armor returned 503")})
        self.assertNotIn("late", done)          # Q1 picks it up in its own window
        self.assertEqual((stats["gateway_other_endpoint"], stats["ignored"], stats["gateway_login_400_unexplained"]), (1, 1, 1))
        self.assertNotIn("secret", alert.to_tsv(rows))

    def test_gateway_candidate_waits_for_ambassador_line(self):
        cx = FakeCoralogix(q3=[armor("a", "/resources/v1/user/id/7", 500, minutes=20)])
        self.assertEqual(collect(cx, settle=T0 + timedelta(minutes=10))[:2], ([], set()))
        self.assertNotIn("q4", cx.calls)

    def test_gateway_outage_is_alerted_at_once_and_only_once(self):
        cx = FakeCoralogix(q3=[armor("gw", "/resources/v2/user/login-details", 504, minutes=20, method="POST")])
        rows, done, _ = collect(cx, settle=T0 + timedelta(minutes=10))
        self.assertEqual([(r["main_system"], r["reason"]) for r in rows], [("Armor (gateway)", "No error logged. Armor returned 504")])
        cx.data["q1"] = [q1("gw", minutes=20, uri=LOGIN)]      # Ambassador's own line turns up later
        self.assertEqual(collect(cx, seen=done)[0], [])


class Window(unittest.TestCase):
    def test_live_window(self):
        now = T0 + timedelta(minutes=60, seconds=30)
        start, end, settle = alert.live_window(now, None)
        self.assertEqual([(t - T0).total_seconds() / 60 for t in (start, end, settle)], [20, 50, 30])
        on_time = (T0 + timedelta(minutes=45)).timestamp()
        self.assertEqual(alert.live_window(now, on_time), (start, end, settle))
        missed = alert.live_window(now, (T0 + timedelta(minutes=30)).timestamp())
        self.assertEqual((missed[0], missed[2]), (T0 + timedelta(minutes=5), settle))
        self.assertEqual(alert.live_window(now, T0.timestamp() - 86400)[0], end - timedelta(minutes=60))
        switched_on = T0 + timedelta(minutes=45)
        self.assertEqual(alert.live_window(now, None, switched_on.timestamp())[0], switched_on)


def reply(status=200, text="", body=None, headers=None):
    return SimpleNamespace(status_code=status, text=text, headers=headers or {}, json=lambda: body)


def ndjson(rows, scan=False):
    return "\n".join(map(json.dumps, [{"queryId": {"queryId": "q"}}, {"result": {"results": [{"userData": json.dumps(r)} for r in rows]}},
                                      {"statistics": {"storage": {"objectStore": {"limits": {"scan": {"reached": scan}}}}}}]))


class CoralogixClient(unittest.TestCase):
    def go(self, replies, minutes=30):
        waits, cx = [], None
        cx = alert.Coralogix("http://cx", "k", sleep=waits.append)
        with mock.patch.object(alert.requests, "post", side_effect=replies) as post, contextlib.redirect_stdout(io.StringIO()):
            try:
                return cx.query("q", T0, T0 + timedelta(minutes=minutes)), waits, post.call_count, cx
            except alert.CoralogixError as e:
                return e, waits, post.call_count, cx

    def test_rate_limit_backs_off_then_works(self):
        out, waits, _, _ = self.go([reply(429), reply(429), reply(200, ndjson([{"a": 1}]))])
        self.assertEqual((out, waits), ([{"a": 1}], [20, 40]))

    def test_gives_up_after_four_tries(self):
        out, waits, n, _ = self.go([reply(429)] * 4)
        self.assertIsInstance(out, alert.CoralogixRateLimited)
        self.assertEqual((waits, n), ([20, 40, 80], 4))

    def test_compile_error_is_not_retried(self):
        out, _, n, _ = self.go([reply(400, "Compilation errors")])
        self.assertIsInstance(out, alert.CoralogixBadQuery)
        self.assertEqual(n, 1)

    def test_truncated_window_is_split(self):
        out, _, n, cx = self.go([reply(200, ndjson([{"a": 0}], scan=True)), reply(200, ndjson([{"a": 1}])), reply(200, ndjson([{"a": 2}]))])
        self.assertEqual((out, n, cx.truncated), ([{"a": 1}, {"a": 2}], 3, False))
        _, _, n, cx = self.go([reply(200, ndjson([{"a": 0}], scan=True))], minutes=1)
        self.assertEqual((n, cx.truncated), (1, True))

    def test_empty_result_vs_empty_response(self):
        self.assertEqual(self.go([reply(200, ndjson([]))])[0], [])
        self.assertIsInstance(self.go([reply(200, "")])[0], alert.CoralogixUnavailable)


class Cause(unittest.TestCase):
    """The headline is always a message that is in the log."""

    def test_real_log_lines(self):
        for name, expected in {
            "business_detail_db_down": ("Core", "Too many connections", "java.sql.SQLNonTransientConnectionException", "APIExceptionHandler"),
            "user_id_db_down": ("Core", "Too many connections", "java.sql.SQLNonTransientConnectionException", "APIExceptionHandler"),
            "business_detail_no_core_line": ("Core", "Could not open JPA EntityManager for transaction", "", "GenericRestClientServiceImpl"),
            "core_html_503": ("Core", "503 Service Temporarily Unavailable", "", "GenericRestClientServiceImpl"),
            "bizapps_timeout": ("Bizapps", "Read timed out", "", "GenericRestClientServiceImpl"),
            "user_id_undefined": ("Ambassador", 'For input string: "undefined"', "java.lang.NumberFormatException", "AmbassadorExceptionHandler"),
            "missing_password": ("Ambassador", "Invalid password", "com.example.ambassador.exception.AmbassadorException", "AmbassadorExceptionHandler"),
        }.items():
            with self.subTest(name):
                c = alert.find_cause(ROWS[name])
                self.assertEqual((c["service"], c["text"], c["error"], c["logger"], c["weak"]), (*expected, False))
                logged = " ".join(f"{r['message']} {r['stack']}" for r in ROWS[name])
                self.assertIn(c["text"], logged)
        self.assertTrue(alert.find_cause(ROWS["core_timeout_sso"])["text"].startswith("Platform-Master - Connection is not available"))
        self.assertIn("temporarily blocked", alert.find_cause(ROWS["account_locked"])["text"])

    def test_an_error_never_seen_before(self):
        line = {"ts": 1, "app": "corebusiness-x", "logger": "a.APIExceptionHandler", "message": "", "exType": "",
                "stack": "org.x.Outer: wrapper text\nCaused by: org.y.Mid: middle\nCaused by: redis.clients.JedisException: Redis is loading the dataset"}
        c = alert.find_cause([line])
        self.assertEqual((c["service"], c["text"], c["outer"]), ("Core", "Redis is loading the dataset", "wrapper text"))
        self.assertEqual(alert.find_cause([{**line, "stack": "java.lang.NullPointerException"}])["text"], "NullPointerException")

    def test_wrappers_and_nothing(self):
        wrapper = [r for r in ROWS["bizapps_timeout"] if "GenericRestClient" not in r["logger"] and "BizappsService" not in r["logger"]]
        self.assertTrue(alert.find_cause(wrapper)["weak"])
        self.assertIsNone(alert.find_cause([]))
        self.assertIsNone(alert.find_cause([{"ts": 1, "app": "ambassador", "logger": None, "message": None, "exType": None, "stack": None}]))


def row(name, trace, minutes=1, uri=DETAIL, status=500):
    return {**alert.make_row(ns(minutes), f"GET {uri}", status, trace, alert.diagnose(ROWS[name])), "id": trace, "cause": alert.find_cause(ROWS[name])}


def nothing(trace, status, minutes=1, service="Armor", path="/resources/v1/user/id/{userId}"):
    return {**alert.make_row(ns(minutes), f"GET {path}", status, trace, alert.diagnose([])), "id": trace,
            "cause": {"service": service, **alert.NOTHING_LOGGED}}


FULL, OUTER = "business_detail_db_down", "business_detail_no_core_line"


class Problems(unittest.TestCase):
    def test_same_cause_is_one_problem_across_endpoints(self):
        [(p, new)] = alert.sort_into_problems([row(OUTER, "a"), row(FULL, "b", 2), row("user_id_db_down", "c", 3, "/ambassador/user/id/{userId}")])
        self.assertEqual((alert.headline(p), p["total"], p["outer_only"], len(new)), ("Core: Too many connections", 3, 1, 3))

    def test_outer_error_joins_a_problem_that_is_already_open(self):
        [(p, _)] = alert.sort_into_problems([row(FULL, "a")])
        [(p, new)] = alert.sort_into_problems([row(OUTER, "b")], [json.loads(json.dumps(p))])
        self.assertEqual((p["total"], p["outer_only"], len(new)), (2, 1, 1))

    def test_headline_improves_when_the_real_cause_arrives_later(self):
        [(p, _)] = alert.sort_into_problems([row(OUTER, "a")])
        self.assertEqual(p["text"], "Could not open JPA EntityManager for transaction")
        [(p, _)] = alert.sort_into_problems([row(FULL, "b")], [p])
        self.assertEqual((p["text"], p["total"], p["outer_only"]), ("Too many connections", 2, 1))

    def test_different_causes_stay_apart_and_numbers_do_not_split(self):
        self.assertEqual(len(alert.sort_into_problems([row(FULL, "a"), row("bizapps_timeout", "b"), nothing("c", 504), nothing("d", 502)])), 3)
        a, b = row("core_timeout_sso", "a"), row("core_timeout_sso", "b")
        b["cause"] = {**b["cause"], "text": b["cause"]["text"].replace("0", "7")}
        self.assertEqual(len(alert.sort_into_problems([a, b])), 1)

    def test_traffic_note(self):
        [(p, _)] = alert.sort_into_problems([nothing("a", 504, 55)])
        minute = lambda n, usual, peak: [{"minute": ns(m), "n": usual if m < 55 else peak} for m in range(43, 57)]
        self.assertEqual(alert.traffic_note(SimpleNamespace(query=lambda *a: minute(0, 359, 3659)), p),
                         "Dashboard traffic jumped from about 360 to 3,700 calls a minute.")
        self.assertIn("was normal, about 400", alert.traffic_note(SimpleNamespace(query=lambda *a: minute(0, 359, 400)), p))
        self.assertEqual(alert.traffic_note(SimpleNamespace(query=lambda *a: []), p), "")


def words(attachment):
    out = []
    for b in attachment["blocks"]:
        out += [b["text"]["text"]] if "text" in b else [e["text"] for e in b["elements"]]
    return "\n".join(out)


class SlackText(unittest.TestCase):
    def test_alert_layout(self):
        rows = [row(FULL, "t1", 1), row(FULL, "t2", 2), row("user_id_db_down", "t3", 3, "/ambassador/user/id/{userId}"), row(OUTER, "t4", 4, status=503)]
        [(p, _)] = alert.sort_into_problems(rows)
        self.assertEqual(words(alert.problem_attachment(p, "*Failing now*", now=T0)), "\n".join([
            "*Failing now*", "Core: Too many connections", "`java.sql.SQLNonTransientConnectionException`, logged by `APIExceptionHandler`",
            "*4 login-flow calls failed*, 10:31–10:34 IST",
            "*Status 500: 3 calls*", "*2*  Business details", "`GET /ambassador/business/detail/{businessId}`",
            "*1*  User details", "`GET /ambassador/user/id/{userId}`",
            "*Status 503: 1 call*", "*1*  Business details", "`GET /ambassador/business/detail/{businessId}`",
            "For 1 of 4 calls, only the outer error had reached Coralogix: Could not open JPA EntityManager for transaction", "Example trace: `t1`"]))

    def test_nothing_logged(self):
        [(p, _)] = alert.sort_into_problems([nothing("a", 504), nothing("b", 502, path="/resources/v2/user/login-details")])
        text = words(alert.problem_attachment(p, now=T0))
        self.assertIn("No error logged for these calls\nArmor returned 502 and 504. Ambassador logged no response or error for them.", text)
        self.assertIn("*1*  Login\n`GET /ambassador/user/login-details`", text)
        [(p, _)] = alert.sort_into_problems([nothing("a", 500, service="Ambassador", path=DETAIL)])
        self.assertIn("Ambassador returned 500 but logged no error.", words(alert.problem_attachment(p)))

    def test_limits(self):
        long = row(FULL, "a" * 32)
        long["cause"] = {**long["cause"], "text": "<&" * 300, "error": "E" * 900}
        rows = [{**long, "endpoint": f"GET /{'e' * 300}{i}", "status": str(400 + i % 9)} for i in range(200)]
        [(p, _)] = alert.sort_into_problems(rows)
        for b in alert.problem_attachment(p, "x")["blocks"]:
            for t in ([b["text"]] if "text" in b else b["elements"]):
                self.assertLessEqual(len(t["text"]), 150 if b["type"] == "header" else 3000)
        self.assertLessEqual(len(alert.tsv_block(rows)), 3000)

    def test_times(self):
        self.assertEqual(alert.ist_range(ns(0), ns(30), T0), "10:30–11:00 IST")
        self.assertEqual(alert.ist_range(ns(0), ns(0), T0), "10:30 IST")
        self.assertEqual(alert.ist_range(ns(0), ns(0), T0 + timedelta(days=2)), "24 Dec 10:30 IST")
        self.assertEqual(alert.ist_range(ns(0), ns(1440), T0), "24 Dec 10:30 – 25 Dec 10:30 IST")
        self.assertEqual([alert.range_label(m) for m in (30, 60, 180)], ["last 30 minutes", "last hour", "last 3 hours"])


class Main(unittest.TestCase):
    """main() end to end, with Coralogix, Slack and the clock faked."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.fail_upload = self.deleted = False
        self.now, self.n = T0 + timedelta(minutes=60), 0
        for k, v in dict(CX_KEY="k", CX_URL="http://cx", SLACK_BOT_TOKEN="xoxb-secret", SLACK_CHANNEL_ID="C1", SLACK_WEBHOOK_URL="",
                         IGNORE_MESSAGES={"invalid password"}, STATE_FILE=os.path.join(self.dir.name, "state.json")).items():
            self.patch(k, v)
        test = self

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return test.now
        self.patch("datetime", Clock)
        p = mock.patch.object(alert.time, "time", side_effect=lambda: self.now.timestamp())
        p.start(); self.addCleanup(p.stop)
        self.fails([("t1", FULL)])
        p = mock.patch.object(alert.requests, "request", side_effect=self.slack)
        p.start(); self.addCleanup(p.stop)

    def patch(self, name, value):
        p = mock.patch.object(alert, name, value)
        p.start(); self.addCleanup(p.stop)

    def use(self, cx):
        self.patch("Coralogix", lambda *_: cx)

    def fails(self, calls, ago=15, **kw):
        at = (self.now - T0).total_seconds() / 60 - ago
        self.use(FakeCoralogix(q1=[q1(t, at, **kw) for t, _ in calls], q2=[r for t, name in calls if name for r in q2(name, t)]))

    def slack(self, http, url, **kw):
        name = url.rsplit("/", 1)[-1]
        self.sent.append((name, kw))
        if name == "files.getUploadURLExternal":
            return reply(body={"ok": not self.fail_upload, "error": "missing_scope", "upload_url": "https://up/secret", "file_id": "F1"})
        if name == "chat.update" and self.deleted:
            return reply(body={"ok": False, "error": "message_not_found"})
        self.n += 1
        return reply(body={"ok": True, "ts": f"ts{self.n}"})

    def main(self, *argv, after=0):
        self.now += timedelta(minutes=after)
        self.out, self.err, self.sent = io.StringIO(), io.StringIO(), []
        with contextlib.redirect_stdout(self.out), contextlib.redirect_stderr(self.err):
            return alert.main(list(argv))

    def names(self):
        return [n for n, _ in self.sent]

    def said(self, i):
        body = self.sent[i][1]["json"]
        return body.get("text", "") + "\n".join(words(a) for a in body.get("attachments", []))

    NEW = ["chat.postMessage", "files.getUploadURLExternal", "secret", "files.completeUploadExternal"]
    MORE = ["chat.update", "files.getUploadURLExternal", "secret", "files.completeUploadExternal"]

    def test_a_long_incident_is_one_message_with_a_thread(self):
        self.assertEqual((self.main(), self.names()), (0, self.NEW))
        self.assertIn("Failing now", self.said(0))
        self.assertIn(b"\tt1\tCore (business)", self.sent[2][1]["data"])
        self.assertEqual(self.sent[3][1]["json"]["thread_ts"], "ts1")
        self.assertEqual((self.main(after=5), self.sent), (0, []))                  # same failure again: silent
        self.fails([("t2", FULL), ("t3", OUTER)])
        self.assertEqual((self.main(after=5), self.names()), (0, self.MORE))        # more of the same: update + thread
        self.assertEqual(self.sent[0][1]["json"]["ts"], "ts1")
        self.assertIn("3 login-flow calls failed", self.said(0))
        self.assertEqual(self.sent[3][1]["json"]["initial_comment"], "2 more failed, 3 in total")
        self.fails([("t4", FULL)])
        self.assertEqual((self.main(after=50), self.names()), (0, self.MORE + ["chat.postMessage"]))    # an hour after the first alert
        reminder = self.sent[4][1]["json"]
        self.assertEqual((reminder["thread_ts"], reminder["reply_broadcast"]), ("ts1", True))
        self.assertIn("Still failing after 1 hour:* Core: Too many connections", reminder["text"])
        self.fails([("t5", FULL)])
        self.main(after=5)
        self.assertEqual(self.names(), self.MORE)                                   # no second reminder yet
        self.use(FakeCoralogix())
        self.assertEqual((self.main(after=25), self.sent), (0, []))
        self.main(after=5)                                                          # 30 quiet minutes
        self.assertEqual(self.names(), ["chat.update", "chat.postMessage"])
        self.assertIn("No new failures since", self.said(0))
        self.assertNotIn("reply_broadcast", self.sent[1][1]["json"])
        self.assertEqual((self.main(after=5), self.sent), (0, []))
        self.fails([("t6", FULL)])
        self.assertEqual((self.main(after=5), self.names()), (0, self.NEW))         # it comes back: a new alert

    def test_two_causes_are_two_alerts(self):
        self.fails([("t1", FULL), ("t2", FULL), ("t3", "bizapps_timeout")])
        self.main()
        self.assertEqual(self.names(), self.NEW * 2)
        self.assertIn("Core: Too many connections", self.said(0))
        self.assertIn("Bizapps: Read timed out", self.said(4))

    def test_alert_message_deleted_by_someone(self):
        self.main()
        self.deleted = True
        self.fails([("t2", FULL)])
        self.main(after=5)
        self.assertEqual(self.names(), ["chat.update"] + self.NEW)
        self.assertIn("2 login-flow calls failed", self.said(1))

    def test_nothing_to_say(self):
        for calls in ([], [("a", "wrong_password")], [("b", "missing_password")]):
            self.fails(calls, uri=LOGIN, status=400)
            self.assertEqual((self.main(), self.sent), (0, []))
        self.assertIn("ignored=1", self.out.getvalue())

    def test_dry_run_touches_nothing(self):
        for args in ([], ["--last", "60"]):
            self.assertEqual(self.main("--dry-run", *args), 0)
            self.assertEqual((self.sent, os.listdir(self.dir.name)), ([], []))
            self.assertIn("\tt1\t", self.out.getvalue())

    def test_check_on_demand(self):
        self.main()
        read = lambda: open(alert.STATE_FILE, "rb", buffering=0).readall()
        state = read()
        self.assertEqual(self.main("--last", "60", "--requester", "U123456"), 0)    # shows failures that were alerted before
        self.assertEqual(self.names(), self.NEW)
        self.assertIn("Login flow check: last hour* (10:30–11:30 IST), requested by <@U123456>\n*1 login-flow call failed*, 1 cause", self.said(0))
        self.assertIn("may be incomplete", self.said(0))
        self.use(FakeCoralogix())
        self.main("--last", "180", "--requester", "<!channel>")
        self.assertEqual(self.names(), ["chat.postMessage"])
        self.assertIn("No login failures found.", self.said(0))
        self.assertNotIn("channel>", self.said(0))
        self.assertEqual(read(), state)                                             # live alerts are not affected

    def test_switched_on_just_now(self):
        self.assertEqual((self.main("--since", str(int(self.now.timestamp()))), self.sent), (0, []))

    def test_min_count_does_not_swallow_failures(self):
        self.patch("ALERT_MIN_COUNT", 2)
        self.assertEqual((self.main(), self.sent), (0, []))
        self.fails([("t1", FULL), ("t2", FULL)])
        self.main()
        self.assertIn("2 login-flow calls failed", self.said(0))

    def test_failure_posted_once_per_30_min_and_run_is_retried(self):
        broken = SimpleNamespace(query=mock.Mock(side_effect=alert.CoralogixRateLimited("HTTP 429")))
        self.use(broken)
        self.assertEqual(self.main(), 1)
        self.assertEqual(self.said(0), ":warning: login-alerter failed: CoralogixRateLimited")
        self.assertEqual((self.main(after=5), self.sent), (1, []))
        self.assertEqual((self.main("--last", "60"), len(self.sent)), (1, 1))       # someone asked: always answer
        self.fails([("t1", FULL)])
        self.assertEqual((self.main(after=5), self.names()), (0, self.NEW))

    def test_slack_down_keeps_the_alert_for_next_run(self):
        with mock.patch.object(alert.requests, "request", side_effect=alert.requests.ConnectionError("xoxb-secret")):
            self.assertEqual(self.main(), 1)
            self.assertNotIn("xoxb-secret", self.out.getvalue() + self.err.getvalue())
        self.assertEqual((self.main(), self.names()), (0, self.NEW))

    def test_second_copy_does_not_run(self):
        with open(alert.STATE_FILE + ".lock", "w") as other:
            alert.fcntl.flock(other, alert.fcntl.LOCK_EX)
            self.assertEqual((self.main(), self.sent), (0, []))
            self.assertIn("previous run still working", self.out.getvalue())

    def test_upload_failure_falls_back_to_thread(self):
        self.fail_upload = True
        self.assertEqual(self.main(), 0)
        self.assertEqual(self.names(), ["chat.postMessage", "files.getUploadURLExternal", "chat.postMessage"])
        self.assertEqual(self.sent[2][1]["json"]["thread_ts"], "ts1")

    def test_webhook_only(self):
        self.patch("SLACK_BOT_TOKEN", ""); self.patch("SLACK_WEBHOOK_URL", "https://hooks/abc")
        self.assertEqual((self.main(), self.names()), (0, ["abc", "abc"]))
        self.assertIn("```time_utc", self.said(1))


if __name__ == "__main__":
    unittest.main()
