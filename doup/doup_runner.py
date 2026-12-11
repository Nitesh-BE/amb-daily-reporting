#!/usr/bin/env python3
"""Generate the doup usage report (downloads/email/schedules + uploads) and post it to Slack.

Started by .github/workflows/doup-report.yml (dispatched by the Cloudflare Worker's /doup
slash command). Posts one progress message, then the summary with the HTML report attached —
same shape as mcp/mcp_runner.py.

Inputs (env): LOOKBACK_HOURS, SLACK_BOT_TOKEN, SLACK_CHANNEL_ID, CORALOGIX_API_KEY, CORALOGIX_BASE_URL.
Set DRY_RUN=true to generate the report without touching Slack — the HTML is written to disk
only, for the workflow to upload as a build artifact instead of posting it.
"""
import os
import sys
import traceback
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import gen_report_doup as doup  # noqa: E402
from slack_client import Slack  # noqa: E402

REPORTED = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "doup_reported")


def reported():
    open(REPORTED, "w").close()


def fmt(n):
    return f"{int(n):,}"


def slack_text(summary, win):
    cats = summary["categories"]
    lines = [f"✅ **doup usage report — {summary['today']}**{win}",
             f"🕒 Period: {summary['period']}", ""]
    for key, label in (("download", "📥 Downloads"), ("email", "✉️ Email"), ("schedule", "🗓️ Schedules")):
        c = cats[key]
        pct = round(c["errors"] / c["total"] * 100, 1) if c["total"] else 0
        lines.append(f"{label}: **{fmt(c['total'])}** requests · {fmt(c['errors'])} errors ({pct}%)")
    avg_min = round(summary["uploads_avg_ms"] / 60000, 1)
    lines.append(f"📤 Uploads: **{fmt(summary['uploads_total'])}** files · "
                 f"{fmt(summary['uploads_incomplete'])} not finished in window · avg flow time {avg_min}m")
    lines += ["", "📎 Full report attached below — download and open in a browser."]
    return "\n".join(lines)


def main():
    env = os.environ.get
    dry_run = env("DRY_RUN", "").strip().lower() in ("1", "true", "yes")
    try:
        lookback_hours = float(env("LOOKBACK_HOURS") or 24)
    except ValueError:
        lookback_hours = 24.0
    channel = env("SLACK_CHANNEL_ID", "")
    slack = None if dry_run else Slack({"bot_token": env("SLACK_BOT_TOKEN", ""), "channel_id": channel})

    now = datetime.now(timezone.utc)
    end_iso = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    start_iso = (now - timedelta(hours=lookback_hours)).strftime("%Y-%m-%dT%H:%M:%SZ")
    today = now.strftime("%Y-%m-%d")
    win = "" if abs(lookback_hours - 24) < 0.01 else f" _(last {lookback_hours:g}h)_"

    header = f"🔄 **doup usage report** — generating…{win}"
    post_id = None
    if not dry_run:
        post_id = slack.post(header + "\n\n_fetching downloads / email / schedules / uploads from Coralogix…_")

    try:
        html, summary = doup.generate(start_iso, end_iso, today)
    except Exception as e:
        traceback.print_exc()
        if not dry_run:
            slack.update(post_id, f"{header}\n\n❌ **Failed** — {str(e)[:300]}")
        reported()
        return 1

    out = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), f"doup_usage_{today}.html")
    with open(out, "w", encoding="utf-8") as f:
        f.write(html)

    if dry_run:
        print(f"[dry-run] report written to {out} — Slack posting skipped.", flush=True)
        reported()
        return 0

    try:
        slack.update(post_id, f"{header}\n\n✅ **Done** — report posted below.")
    except Exception:
        pass
    slack.upload(out, text=slack_text(summary, win), filename=os.path.basename(out))
    reported()
    return 0


if __name__ == "__main__":
    sys.exit(main())
