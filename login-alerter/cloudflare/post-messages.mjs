// Posts the two messages to pin. Only needed once, or again if someone deletes them:
//   SLACK_BOT_TOKEN=... node post-messages.mjs <channel id> '<flag JSON from: wrangler kv key get alerts --binding STATE --remote>'
import { checkMessage, switchMessage } from "./messages.js";

const [channel, flag] = process.argv.slice(2);
for (const message of [switchMessage(JSON.parse(flag || '{"on":false}')), checkMessage()]) {
  const res = await fetch("https://slack.com/api/chat.postMessage", {
    method: "POST",
    headers: { Authorization: `Bearer ${process.env.SLACK_BOT_TOKEN}`, "Content-Type": "application/json; charset=utf-8" },
    body: JSON.stringify({ channel, ...message }),
  });
  const j = await res.json();
  console.log(message.text, j.ok ? `posted ${j.ts}` : `failed: ${j.error}`);
}
