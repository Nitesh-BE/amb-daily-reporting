# login-alerter

Posts a Slack alert when calls in the Birdeye dashboard login flow fail. Runs every 5 minutes.
**No new failures = no message.** It is standalone: it shares no code, state or schedule with the AMB, MCP or doup reports.

- **Covers:** login (password, 2FA wrapper, SSO), `GET user/id/{userId}`, `GET business/detail/{businessId}`
- **Alerts on:** HTTP status 400 and above
- **Never alerts on:** 401, wrong username/password (code 1003), gateway 429
- **How:** fixed Coralogix queries plus regexes. No AI at runtime.

## Run

Needs Python 3.10+ and `pip install requests`.

```bash
python alert.py --dry-run
```

`--dry-run` prints the TSV and touches neither Slack nor the state file. Add a time range to look at the past:

```bash
python alert.py --dry-run --start 2026-12-24T05:00:00Z --end 2026-12-24T06:00:00Z
```

`--start/--end` **without** `--dry-run` posts that range to Slack.

## Settings (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `CORALOGIX_API_KEY`, `CORALOGIX_API_BASE_URL` | required | e.g. `https://api.cx498.coralogix.com` |
| `SLACK_BOT_TOKEN` + `SLACK_CHANNEL_ID` | | Bot with `chat:write` and `files:write`, invited to the channel |
| `SLACK_WEBHOOK_URL` | | Used only if the bot settings are missing. Up to 20 TSV rows, no file |
| `STATE_FILE` | `login_alerter_state.json` | Must survive between runs, otherwise failures are alerted repeatedly |
| `IGNORE_CODES` | `1003` | The live setup uses `1003,2163`, which also mutes locked accounts |
| `GATEWAY_IGNORE_STATUS` | `429` | Gateway statuses to skip |
| `ALERT_MIN_COUNT` | `1` | Smallest number of new failures worth a message |
| `LAG_MIN` / `LOOKBACK_MIN` | `10` / `30` | Each run reads from 40 to 10 minutes ago |
| `INTERVAL_MIN` | `5` | Must match the schedule |
| `MAX_CATCHUP_MIN` | `60` | After missed runs, how far back to reach |

## Schedule (live setup)

```
Cloudflare Worker "login-alerter-timer" (every 5 min) -> GitHub workflow login-alerter.yml -> alert.py -> #amb-daily-report
```

| File | Role |
|---|---|
| `login-alerter/cloudflare/` | The timer. Its own Worker, not the AMB one. Deploy by hand: `cd login-alerter/cloudflare && wrangler deploy` |
| `.github/workflows/login-alerter.yml` | Runs the script. Channel and `IGNORE_CODES` are set here |

- The Worker needs one secret, `GITHUB_TOKEN`: a fine-grained token for this repo only, with **Actions: read and write**. When it expires, alerts stop.
- State between runs is kept in the GitHub Actions cache.
- To pause alerts: disable the "Login Alerter" workflow in the Actions tab.
- This repo is public, so are its run logs. A normal run prints counts only; do not run `--dry-run` in the workflow.

## Other ways to run it

**cron** (one line; keep the secrets in a file only that user can read):

```
*/5 * * * * cd /opt/login-alerter && set -a && . ./env && set +a && python3 alert.py >> alerter.log 2>&1
```

**Kubernetes** (the volume keeps the state between runs):

```yaml
apiVersion: batch/v1
kind: CronJob
metadata: {name: login-alerter}
spec:
  schedule: "*/5 * * * *"
  concurrencyPolicy: Forbid
  jobTemplate:
    spec:
      backoffLimit: 0
      activeDeadlineSeconds: 900
      template:
        spec:
          restartPolicy: Never
          containers:
            - name: login-alerter
              image: <image with python 3.10+, requests and alert.py>
              command: ["python", "/app/alert.py"]
              envFrom: [{secretRef: {name: login-alerter}}]
              env: [{name: STATE_FILE, value: /state/state.json}]
              volumeMounts: [{name: state, mountPath: /state}]
          volumes:
            - name: state
              persistentVolumeClaim: {claimName: login-alerter-state}
```

## How it behaves

- **Each failure is alerted once.** Trace ids are remembered for 2 hours.
- **Late logs:** if a failed call has no error log yet, it waits for later runs (about 20 more minutes) before being reported as `UNKNOWN`.
- **How fast:** normally 10–15 minutes after the failure, because Coralogix's archive is that far behind. Gateway 502/503/504 (Ambassador unreachable) is alerted without the extra wait.
- **Gateway rows:** when only Armor logged a failure, the trace is looked up first. It is dropped if it went to another endpoint or was a wrong password, and credited to Core if Core failed. `/resources/v1/user/login` is skipped: it is the webform login, dashboard logins use `/resources/v2/`. A login 400 with no explanation in any log is not alerted, because it may be a wrong password.
- **If the alerter itself fails:** it posts `login-alerter failed: <error>` at most once per 30 minutes, exits non-zero, and the next run covers the gap.
- **If Slack is down:** nothing is marked as sent, so the next run posts it.
- **stdout** shows counts only, including the ignored wrong-password count.

## Tests

```bash
python -m unittest discover -s tests
```

Offline, no credentials needed. `tests/fixtures/q2_rows.json` holds real log lines with emails and ids removed.
Re-test Q1–Q4 against Coralogix before changing them.
