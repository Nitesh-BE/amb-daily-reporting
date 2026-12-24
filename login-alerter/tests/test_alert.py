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
        name = "q1" if q == alert.Q1 else "q3" if q == alert.Q3 else "q4" if "startsWith('ambassador')" in q else "q2"
        self.calls.append(name)
        return [dict(r) for r in self.data[name] if name in ("q1", "q3") or f"'{r['traceId']}'" in q]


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
            "gw": ("GET /resources/v1/user/id/{userId}", "Armor (gateway)", "Armor returned 503")})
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
        self.assertEqual([(r["main_system"], r["reason"]) for r in rows], [("Armor (gateway)", "Armor returned 504")])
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


class Main(unittest.TestCase):
    """main() end to end, with Coralogix and Slack faked."""

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.sent, self.fail_upload = [], False
        for k, v in dict(CX_KEY="k", CX_URL="http://cx", SLACK_BOT_TOKEN="xoxb-secret", SLACK_CHANNEL_ID="C1", SLACK_WEBHOOK_URL="",
                         STATE_FILE=os.path.join(self.dir.name, "state.json")).items():
            self.patch(k, v)
        self.use(FakeCoralogix(q1=[self.recent(q1("t1"))], q2=q2("business_detail_db_down", "t1")))
        p = mock.patch.object(alert.requests, "request", side_effect=self.slack)
        p.start(); self.addCleanup(p.stop)

    def patch(self, name, value):
        p = mock.patch.object(alert, name, value)
        p.start(); self.addCleanup(p.stop)

    def use(self, cx):
        self.patch("Coralogix", lambda *_: cx)

    @staticmethod
    def recent(row):
        return {**row, "ts": int((datetime.now(timezone.utc) - timedelta(minutes=15)).timestamp()) * 10**9}

    def slack(self, http, url, **kw):
        self.sent.append((url.rsplit("/", 1)[-1], kw))
        if url.endswith("getUploadURLExternal"):
            return reply(body={"ok": not self.fail_upload, "error": "missing_scope", "upload_url": "https://up/secret", "file_id": "F1"})
        return reply(body={"ok": True, "ts": "111.222"})

    def main(self, *argv):
        self.out, self.err, self.sent = io.StringIO(), io.StringIO(), []
        with contextlib.redirect_stdout(self.out), contextlib.redirect_stderr(self.err):
            return alert.main(list(argv))

    def names(self):
        return [n for n, _ in self.sent]

    def test_alerts_once(self):
        self.assertEqual(self.main(), 0)
        self.assertEqual(self.names(), ["chat.postMessage", "files.getUploadURLExternal", "secret", "files.completeUploadExternal"])
        self.assertIn(b"\tt1\tCore (business)", self.sent[2][1]["data"])
        self.assertEqual(self.main(), 0)
        self.assertEqual(self.sent, [])         # same failure again: silent
        self.assertIn("new failures 0", self.out.getvalue())

    def test_second_copy_does_not_run(self):
        with open(alert.STATE_FILE + ".lock", "w") as other:
            alert.fcntl.flock(other, alert.fcntl.LOCK_EX)
            self.assertEqual((self.main(), self.sent), (0, []))
            self.assertIn("previous run still working", self.out.getvalue())

    def test_no_failures_no_message(self):
        self.use(FakeCoralogix())
        self.assertEqual((self.main(), self.sent), (0, []))

    def test_ignored_only_no_message(self):
        self.use(FakeCoralogix(q1=[self.recent(q1("t9", uri=LOGIN, status=400))], q2=q2("wrong_password", "t9")))
        self.assertEqual((self.main(), self.sent), (0, []))
        self.assertIn("ignored=1", self.out.getvalue())

    def test_dry_run_touches_nothing(self):
        self.assertEqual(self.main("--dry-run"), 0)
        self.assertEqual((self.sent, os.listdir(self.dir.name)), ([], []))
        self.assertIn("\tt1\t", self.out.getvalue())

    def test_min_count_does_not_swallow_failures(self):
        self.patch("ALERT_MIN_COUNT", 2)
        self.assertEqual((self.main(), self.sent), (0, []))
        self.use(FakeCoralogix(q1=[self.recent(q1("t1")), self.recent(q1("t2"))],
                               q2=q2("business_detail_db_down", "t1") + q2("business_detail_db_down", "t2")))
        self.main()
        self.assertIn("2 failed calls", self.sent[0][1]["json"]["text"])

    def test_failure_posted_once_per_30_min_and_run_is_retried(self):
        broken = SimpleNamespace(query=mock.Mock(side_effect=alert.CoralogixRateLimited("HTTP 429")))
        good = FakeCoralogix(q1=[self.recent(q1("t1"))], q2=q2("business_detail_db_down", "t1"))
        self.use(broken)
        self.assertEqual(self.main(), 1)
        self.assertEqual(self.sent[0][1]["json"]["text"], ":warning: login-alerter failed: CoralogixRateLimited")
        self.assertEqual((self.main(), self.sent), (1, []))
        self.use(good)
        self.assertEqual((self.main(), self.names()[0]), (0, "chat.postMessage"))

    def test_slack_down_keeps_the_alert_for_next_run(self):
        with mock.patch.object(alert.requests, "request", side_effect=alert.requests.ConnectionError("xoxb-secret")):
            self.assertEqual(self.main(), 1)
            self.assertNotIn("xoxb-secret", self.out.getvalue() + self.err.getvalue())
        self.assertEqual((self.main(), self.names()[0]), (0, "chat.postMessage"))

    def test_upload_failure_falls_back_to_thread(self):
        self.fail_upload = True
        self.assertEqual(self.main(), 0)
        self.assertEqual(self.names(), ["chat.postMessage", "files.getUploadURLExternal", "chat.postMessage"])
        self.assertEqual(self.sent[2][1]["json"]["thread_ts"], "111.222")

    def test_webhook_only(self):
        self.patch("SLACK_BOT_TOKEN", ""); self.patch("SLACK_WEBHOOK_URL", "https://hooks/abc")
        self.assertEqual((self.main(), self.names()), (0, ["abc"]))
        self.assertIn("```time_utc", self.sent[0][1]["json"]["blocks"][-1]["text"]["text"])


class SlackText(unittest.TestCase):
    def test_limits(self):
        c = {"system": "S" * 900, "reason": "<&" * 900, "root_cause": "R" * 900}
        rows = [alert.make_row(ns(i), f"GET /e{i}", 500, "a" * 32, {**c, "reason": c["reason"] + str(i % 40)}) for i in range(200)]
        _, blocks = alert.slack_message(rows, T0, T0 + timedelta(minutes=30))
        self.assertLessEqual(max(len(b["text"]["text"]) for b in blocks), 3000)
        self.assertLessEqual(len(blocks), 50)
        self.assertEqual(blocks[-1]["text"]["text"], "... 185 more, see TSV")
        self.assertLessEqual(len(alert.tsv_block(rows)), 3000)

    def test_backfill_is_labelled(self):
        rows = [alert.make_row(ns(1), "GET /x", 500, "t", alert.diagnose([]))]
        text = lambda **kw: alert.slack_message(rows, T0, T0 + timedelta(minutes=2), **kw)[1][0]["text"]["text"]
        self.assertIn("Not a live alert", text(backfill=True))
        self.assertNotIn("Not a live alert", text())

    def test_never_mentions_ignored(self):
        rows = [alert.make_row(ns(1), "GET /x", 500, "t", alert.diagnose(ROWS["business_detail_db_down"]))]
        self.assertNotIn("ignored", json.dumps(alert.slack_message(rows, T0, T0 + timedelta(minutes=30))))


if __name__ == "__main__":
    unittest.main()
