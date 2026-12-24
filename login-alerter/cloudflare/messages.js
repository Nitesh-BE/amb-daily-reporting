// The two pinned Slack messages: the ON/OFF switch and the on-demand check.

const mrkdwn = text => ({ type: "mrkdwn", text });
const button = (text, action_id, value, style, confirm) =>
  ({ type: "button", text: { type: "plain_text", text }, action_id, value, style, ...(confirm ? { confirm } : {}) });

export const RANGES = [["30", "Last 30 minutes"], ["60", "Last hour"], ["180", "Last 3 hours"], ["360", "Last 6 hours"], ["720", "Last 12 hours"], ["1440", "Last 24 hours"]];

const when = ms => new Date(ms).toLocaleString("en-GB",
  { timeZone: "Asia/Kolkata", day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit", hour12: false }) + " IST";

export function switchMessage(flag) {
  const changed = flag.by ? `Turned ${flag.on ? "on" : "off"} by <@${flag.by}>, ${when(flag.at)}` : "Not turned on yet";
  const off = { title: { type: "plain_text", text: "Turn off login alerts?" }, confirm: { type: "plain_text", text: "Turn off" }, deny: { type: "plain_text", text: "Cancel" },
    text: { type: "plain_text", text: "Nobody will be told about login failures until someone turns them on again." } };
  return {
    text: `Login alerts are ${flag.on ? "ON" : "OFF"}`,
    blocks: [
      { type: "section",
        text: mrkdwn(flag.on
          ? "*:large_green_circle: Login alerts are ON*\nThe login flow is checked every 5 minutes. New failures are posted in this channel."
          : "*:red_circle: Login alerts are OFF*\nLogin failures are not being posted."),
        accessory: flag.on ? button("Turn OFF", "login_switch", "off", "danger", off) : button("Turn ON", "login_switch", "on", "primary") },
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
      { type: "context", elements: [mrkdwn("Works even when login alerts are off. Wrong passwords and locked accounts are left out.")] },
    ],
  };
}
