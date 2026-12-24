// Posts the two messages to pin, or updates them in place (they stay pinned) when their timestamps are given:
//   SLACK_BOT_TOKEN=... node post-messages.mjs <channel id> <flag JSON> [switch message ts] [check message ts]
// Flag JSON: wrangler kv key get alerts --binding STATE --remote   ('{"on":false}' if there is none yet)
import { checkMessage, switchMessage } from "./messages.js";

const [channel, flag, switchTs, checkTs] = process.argv.slice(2);
for (const [message, ts] of [[switchMessage(JSON.parse(flag)), switchTs], [checkMessage(), checkTs]]) {
  const res = await fetch(`https://slack.com/api/chat.${ts ? "update" : "postMessage"}`, {
    method: "POST",
    headers: { Authorization: `Bearer ${process.env.SLACK_BOT_TOKEN}`, "Content-Type": "application/json; charset=utf-8" },
    body: JSON.stringify({ channel, ...(ts ? { ts } : {}), ...message }),
  });
  const j = await res.json();
  console.log(message.text, "|", j.ok ? `${ts ? "updated" : "posted"} ${j.ts}` : `failed: ${j.error}`);
}
