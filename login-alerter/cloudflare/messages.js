// The two pinned Slack messages: the ON/OFF switch and the on-demand check.
// The texts describe what alert.py and login-alerter.yml do: change them together.

const mrkdwn = text => ({ type: "mrkdwn", text });
const button = (text, action_id, value, style, confirm) =>
  ({ type: "button", text: { type: "plain_text", text }, action_id, value, style, ...(confirm ? { confirm } : {}) });

export const RANGES = [["30", "Last 30 minutes"], ["60", "Last hour"], ["180", "Last 3 hours"], ["360", "Last 6 hours"], ["720", "Last 12 hours"], ["1440", "Last 24 hours"]];

const when = ms => new Date(ms).toLocaleString("en-GB",
  { timeZone: "Asia/Kolkata", day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit", hour12: false }) + " IST";

const HOW_ALERTS_WORK = [
  "*When alerts are ON*",
  "•  *Checked:* every 5 minutes. One failed call is enough for an alert.",
  "•  *Posted:* usually 10–15 minutes after the failure, up to about 40 if its logs arrive late.",
  "•  *Same cause again:* the alert is updated and the new calls go in its thread, not in a new message.",
  "•  *Still failing:* a reminder in the channel every hour.",
  "•  *30 minutes without new failures:* the alert changes to \"No new failures\". If it comes back, you get a new alert.",
].join("\n");

const WHAT_IS_CHECKED = [
  "*Calls checked*",
  "•  *Login:* `POST /ambassador/user/login-details`, `POST /ambassador/user/login`, `POST /ambassador/user/login/external` (SSO)",
  "•  *User details:* `GET /ambassador/user/id/{userId}`",
  "•  *Business details:* `GET /ambassador/business/detail/{businessId}`",
].join("\n");

const WHAT_COUNTS = [
  "*Counted as failed*",
  "•  Status 400 and above, for example 400, 404, 500, 502, 503 and 504",
  "*Left out*",
  "•  401 (not logged in or session expired) and 429 (rate limit at the gateway)",
  "•  Wrong password (code 1003), locked account (code 2163) and \"Invalid password\"",
].join("\n");

export function switchMessage(flag) {
  const changed = flag.by ? `Turned ${flag.on ? "on" : "off"} by <@${flag.by}>, ${when(flag.at)}` : "Not turned on yet";
  const off = { title: { type: "plain_text", text: "Turn off login alerts?" }, confirm: { type: "plain_text", text: "Turn off" }, deny: { type: "plain_text", text: "Cancel" },
    text: { type: "plain_text", text: "Nobody will be told about login failures until someone turns them on again." } };
  return {
    text: `Login alerts are ${flag.on ? "ON" : "OFF"}`,
    blocks: [
      { type: "section",
        text: mrkdwn(flag.on
          ? "*:large_green_circle: Login alerts are ON*\nNew login failures are posted in this channel."
          : "*:red_circle: Login alerts are OFF*\nLogin failures are not being posted."),
        accessory: flag.on ? button("Turn OFF", "login_switch", "off", "danger", off) : button("Turn ON", "login_switch", "on", "primary") },
      { type: "section", text: mrkdwn(HOW_ALERTS_WORK) },
      { type: "context", elements: [mrkdwn(changed)] },
    ],
  };
}

export function checkMessage() {
  const options = RANGES.map(([value, text]) => ({ text: { type: "plain_text", text }, value }));
  return {
    text: "Check login failures now",
    blocks: [
      { type: "section", text: mrkdwn("*:mag: Check login failures now*\nPick a time range. The result is posted here, even if nothing failed.") },
      { type: "actions", block_id: "login_check", elements: [
        { type: "static_select", action_id: "login_range", options, initial_option: options[1] },
        button("Check now", "login_check", "check", "primary"),
      ] },
      { type: "section", text: mrkdwn(WHAT_IS_CHECKED) },
      { type: "section", text: mrkdwn(WHAT_COUNTS) },
      { type: "context", elements: [mrkdwn("Works even when login alerts are off. The alerts check the same calls. Logs arrive late, so the last 10 minutes may be incomplete.")] },
    ],
  };
}
