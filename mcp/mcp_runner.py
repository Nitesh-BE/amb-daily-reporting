#!/usr/bin/env python3
"""Generate the ReportPulse MCP usage report and deliver it to Slack.

Started by .github/workflows/mcp-report.yml (dispatched by the Cloudflare Worker when someone submits
the "MCP usage report" form in Slack). Streams progress into one live-updating Slack message, then
posts the summary with the HTML dashboard attached.

Inputs (env): MCP_START, MCP_END (YYYY-MM-DD, UTC), MCP_LABEL, MCP_BIZ, MCP_BN, MCP_USERS ("" = all),
MCP_TOP_USERS (0 = keep users out of the Slack message), MCP_REQUESTER (Slack user id),
SLACK_BOT_TOKEN, SLACK_CHANNEL_ID, CORALOGIX_API_KEY, CORALOGIX_BASE_URL.
"""
import os
import sys
import threading
import time
import traceback

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import mcp_report  # noqa: E402
from slack_client import Slack  # noqa: E402

UPDATE_EVERY = 4.0
# Written once this script has told Slack how the request ended, so the workflow's
# "run failed" fallback message only fires when the script itself could not.
REPORTED = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "mcp_reported")


def reported():
    open(REPORTED, "w").close()


def fmt(n):
    return f"{int(round(n)):,}"


def count(n, one, many=None):
    return f"{fmt(n)} {one if n == 1 else (many or one + 's')}"


def slack_text(model, label, scope, who="", top_users=0):
    """The Slack summary posted with the dashboard. Every figure here is also in the dashboard."""
    s = mcp_report.summary(model, top_users)
    days, a = model["days"], model.get("attribution")
    lines = [f"✅ **ReportPulse MCP usage — {label}** ({days[0]}" + ("" if len(days) == 1 else f" → {days[-1]}") + ", UTC)",
             f"🔎 Scope: {scope}{who}", "",
             f"🛠️ **{count(s['calls'], 'tool call')}**" + (" _(tied to this scope)_" if a else " _(all users, exact)_")
             + (f" · 👥 {count(s['callers'], 'user')} called a tool" if a else ""),
             f"🏢 **{count(s['accounts'], 'account')}** · 📍 {count(s['bns'], 'business number')} · "
             f"👤 **{count(s['users'], 'signed-in user')}** ({fmt(s['internal'])} internal) · {count(s['requests'], 'sign-in')}"]
    if model.get("unmatched"):
        lines.append("⚠️ No activity in this window for: " + ", ".join(map(str, model["unmatched"])))
    lines += ["⚠️ " + n for n in model["notes"] if n.startswith("Each id has activity on its own")]
    if s["top_accounts"]:
        lines.append("🔺 Top accounts by sign-ins: " + ", ".join(f"{x} ({fmt(n)})" for x, n in s["top_accounts"]))
    if s["top_users"]:
        lines.append("👥 Top users by sign-ins (masked): " + ", ".join(f"`{u}` ({fmt(n)})" for u, n in s["top_users"]))
    if s["top_tools"]:
        lines.append("🧰 Top tools by calls: " + ", ".join(f"`{t}` ({fmt(n)})" for t, n in s["top_tools"]))
    if s["top_agents"]:
        lines.append("🤖 Agents by calls: " + ", ".join(f"{x} ({fmt(n)})" for x, n in s["top_agents"]))
    lines += ["", "📎 Full interactive report attached — download and open in a browser. Internal use only."]
    if a:
        lost = a["all"] - a["tied"]
        lines.append(f"_Everything above is limited to this scope. Tool calls are tied to accounts/users through their sign-in line "
                     f"({fmt(a['direct'])}) or agent session ({fmt(a['session'])})"
                     + (f"; across all accounts {fmt(lost)} of {fmt(a['all'])} calls in this window ({lost / a['all'] * 100:.0f}%) "
                        f"could not be tied to anyone, so this scope may be missing a few._" if lost and a["all"] else "._"))
    else:
        lines.append("_All accounts and users. Per-user tool calls in the dashboard are estimates (the tool-call log has no user id)._")
    return "\n".join(lines)


def main():
    env = os.environ.get
    start, end = env("MCP_START", ""), env("MCP_END") or env("MCP_START", "")
    label = env("MCP_LABEL") or (start if start == end else f"{start} → {end}")
    requester = env("MCP_REQUESTER", "")
    top_users = int(env("MCP_TOP_USERS") or 0)
    slack = Slack({"bot_token": env("SLACK_BOT_TOKEN", ""), "channel_id": env("SLACK_CHANNEL_ID", "")})

    try:
        biz = mcp_report.parse_ids(env("MCP_BIZ"), "Business id")
        users = mcp_report.parse_ids(env("MCP_USERS"), "User id")
        bn = mcp_report.parse_ids(env("MCP_BN"), "Business number")
    except ValueError as e:
        slack.post(f"❌ **MCP usage report** — {e}")
        reported()
        return 1
    scope = mcp_report.scope_text(biz, users, bn)
    who = f" · requested by <@{requester}>" if requester else ""
    window = start if start == end else f"{start} → {end}"
    header = f"📊 **MCP usage report** — {label} ({window}, UTC) · {scope}{who}"
    post_id = slack.post(header + "\n\n▱▱▱▱  _starting…_")

    # Progress in 4 simple steps instead of raw query counts (a "since launch" report is ~130 queries).
    # Steps 1-3 split the Coralogix fetching into thirds; step 4 is checking + building + uploading.
    state = {"step": 0}
    lock = threading.Lock()

    def show(step, text):
        try:
            slack.update(post_id, f"{header}\n\n{'▰' * step}{'▱' * (4 - step)}  Step {step} of 4 · {text}")
        except Exception:
            pass

    def progress(i, n, job):
        step = 4 if i >= n else min(3, 1 + 3 * i // n)
        with lock:
            if step <= state["step"]:
                return
            state["step"] = step
        show(step, "Checking the numbers and building the dashboard…" if step == 4 else
             ("Fetching data from Coralogix…", "Still fetching data…", "Almost done fetching…")[step - 1])

    show(1, "Fetching data from Coralogix…")
    state["step"] = 1

    try:
        html, model, problems = mcp_report.generate(
            start, end, biz, users, label, bn=bn, cache_dir=env("MCP_CACHE_DIR", ".mcp_usage_cache"), progress=progress)
    except Exception as e:
        traceback.print_exc()
        slack.update(post_id, f"{header}\n\n❌ **Failed** — {str(e)[:300]}")
        reported()
        return 1

    if problems:
        slack.update(post_id, f"{header}\n\n⚠️ **Not posted** — the numbers did not match Coralogix's control counts, "
                              f"so the report could be incomplete. Try again in a few minutes.\n```\n" + "\n".join(problems[:8]) + "\n```")
        reported()
        return 2

    days = model["days"]
    out = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), f"ReportPulse_MCP_usage_{days[0]}_{days[-1]}.html")
    with open(out, "w", encoding="utf-8") as f:
        f.write(html)

    text = slack_text(model, label, scope, who, top_users)

    try:
        slack.update(post_id, f"{header}\n\n▰▰▰▰  ✅ **Done** — report posted below.")
    except Exception:
        pass
    slack.upload(out, text=text, filename=os.path.basename(out))
    reported()
    return 0


if __name__ == "__main__":
    sys.exit(main())
