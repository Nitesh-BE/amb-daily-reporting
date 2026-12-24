// Login alerter: starts the "Login Alerter" GitHub workflow, and runs its two pinned Slack messages.
// What counts as a failure and what gets posted is all in login-alerter/alert.py.
//
// No public URL. Button clicks reach fetch() from the AMB Worker, which receives every click of the Slack app
// and has already checked Slack's signature.
import { RANGES, switchMessage } from "./messages.js";

const FLAG = "alerts";      // KV: { on, by, at }

export default {
  async scheduled(_event, env) {
    const flag = await readFlag(env);
    if (flag.on) await startWorkflow(env, { since: String(Math.floor(flag.at / 1000)) });    // a failure shows as a failed cron run in Cloudflare
  },

  async fetch(request, env, ctx) {
    const p = await request.json();
    const act = (p.actions || [])[0] || {}, user = (p.user || {}).id || "", channel = (p.channel || {}).id || "";
    if (channel === env.CHANNEL) {
      if (act.action_id === "login_switch") ctx.waitUntil(flip(env, p.response_url, act.value === "on", user));
      if (act.action_id === "login_check") ctx.waitUntil(check(env, p, user));
    }
    return new Response("ok");      // Slack wants an answer within 3 seconds; the work continues in waitUntil
  },
};

async function readFlag(env) {
  return (await env.STATE.get(FLAG, "json")) || { on: false };
}

async function flip(env, responseUrl, on, user) {
  let flag = await readFlag(env);
  if (flag.on !== on) {
    const next = { on, by: user, at: Date.now() };
    if (on) {       // only say ON if a run can really be started
      try { await startWorkflow(env, { since: String(Math.floor(next.at / 1000)) }); }
      catch (e) { return reply(responseUrl, { response_type: "ephemeral", replace_original: false, text: `:warning: Login alerts are still OFF: ${e.message}.` }); }
    }
    await env.STATE.put(FLAG, JSON.stringify(next));
    flag = next;
  }
  await reply(responseUrl, { replace_original: true, ...switchMessage(flag) });     // also corrects a message that was out of date
}

async function check(env, p, user) {
  const picked = ((((p.state || {}).values || {}).login_check || {}).login_range || {}).selected_option || {};
  const [minutes, label] = RANGES.find(([value]) => value === picked.value) || RANGES[1];
  try { await startWorkflow(env, { last: minutes, requester: user }); }
  catch (e) { return reply(p.response_url, { response_type: "ephemeral", replace_original: false, text: `:warning: Couldn't start the check: ${e.message}.` }); }
  await reply(p.response_url, { response_type: "in_channel", replace_original: false,
    text: `⏳ <@${user}> asked for a login failure check: *${label.toLowerCase()}*. The result will be here in about a minute.` });
}

function reply(url, body) {
  return fetch(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
}

// The AMB Worker starts the workflow for us: it already has a GitHub token, so this Worker needs none.
async function startWorkflow(env, inputs) {
  let last = "";
  for (let attempt = 0; attempt < 3; attempt++) {
    if (attempt) await new Promise(r => setTimeout(r, 3000));
    try {
      const res = await env.AMB.fetch("https://amb/login-run", { method: "POST", body: JSON.stringify(inputs) });
      if (res.ok) return;
      last = `HTTP ${res.status}`;
      if ([401, 403, 404, 422].includes(res.status)) break;     // bad token or setup: retrying cannot help
    } catch (e) {
      last = e.name;
    }
  }
  throw new Error(`GitHub did not start the workflow (${last})`);
}
