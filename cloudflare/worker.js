// Cloudflare Worker — always-on trigger for the Ambassador bot report.
//
// INSTANT: a RingCentral webhook subscription pushes new posts to this Worker
// the moment they're typed, so /gr is acknowledged within ~1–2 seconds.
// The per-minute poll stays as a safety net (if a webhook is ever missed) and
// runs the scheduled ("/gr in 10m") reports. Both paths de-dup by post id.
//
// Multi-team: watches every team in WATCHED_TEAMS; each report posts back to the
// team the command came from. Daily (10:00 IST) posts to DAILY_GROUP_ID.
//
// Slack: /gr, /mcp and /doup are Slack slash commands POSTed to /slack/command (signed with
// SLACK_SIGNING_SECRET). Slack channel ids (C…/G…) route to Slack, numeric
// ids to RingCentral, so both platforms run side by side during the cutover.
// /doup analyses doup's downloads/email/schedules/uploads, all from Coralogix —
// see .github/workflows/doup-report.yml and doup/.

export default {
  async scheduled(event, env, ctx) {
    // Single cron now (`* * * * *`): the every-minute tick drives BOTH the /gr
    // poll AND the daily send (see maybeRunDaily). Any cron invocation → tick,
    // so even a stray/legacy daily cron just runs a guarded tick, never a double.
    // This is deliberate: the per-minute cron is the one trigger that has proven
    // reliable, so the 10:00 daily now rides on it instead of a separate cron
    // (a separate `30 4 * * 1-5` cron was silently dropped by a redeploy once).
    ctx.waitUntil(tick(env));
  },

  async fetch(request, env, ctx) {
    // 0) Slack slash command (/gr) — Slack POSTs a signed form here
    if (request.method === "POST" && new URL(request.url).pathname === "/slack/command") {
      return handleSlackCommand(request, env, ctx);
    }
    // 0b) Slack interactivity: the MCP report button + form (Block Kit modal)
    if (request.method === "POST" && new URL(request.url).pathname === "/slack/interact") {
      return handleSlackInteract(request, env, ctx);
    }
    // 1) RingCentral webhook validation handshake
    const vt = request.headers.get("Validation-Token");
    if (vt) return new Response("", { status: 200, headers: { "Validation-Token": vt } });
    // 2) RingCentral event push (instant path)
    if (request.method === "POST") {
      let body = null; try { body = await request.json(); } catch {}
      if (body && body.body) await handleWebhookEvent(env, body.body);
      return new Response("ok\n");
    }
    // 3) GET: health / status / manual run
    const url = new URL(request.url);
    if (url.searchParams.get("run")) {
      const h = parseFloat(url.searchParams.get("hours") || "24") || 24;
      const team = url.searchParams.get("team") || (await dailyTargets(env))[0];
      const ok = await dispatch(env, h, "manual (URL)", team);
      return new Response(ok ? `dispatched (team ${team}, ${h}h)\n` : "GITHUB_TOKEN not set\n");
    }
    if (url.searchParams.get("sub")) {
      if (url.searchParams.get("sub") === "force") await env.LASTSEEN.delete("sub");
      await ensureSubscription(env);
      return new Response(JSON.stringify(JSON.parse((await env.LASTSEEN.get("sub")) || "null"), null, 2) + "\n");
    }
    if (url.searchParams.get("status")) {
      const pending = JSON.parse((await env.LASTSEEN.get("scheduled")) || "[]");
      const sub = JSON.parse((await env.LASTSEEN.get("sub")) || "null");
      return new Response(JSON.stringify({ alive: true, dailyTargets: await dailyTargets(env), pending, sub }, null, 2) + "\n");
    }
    return new Response("AMB bot worker is alive\n");
  },
};

// Teams the bot serves = the teams it's actually a MEMBER of. We learn each one
// the first time the webhook delivers a post from it (the bot only receives
// events for teams it belongs to). WATCHED_TEAMS is an optional always-on seed.
async function getMemberTeams(env) {
  const set = new Set((env.WATCHED_TEAMS || env.RC_GROUP_ID || "").split(",").map(s => s.trim()).filter(Boolean));
  try {
    const m = JSON.parse((await env.LASTSEEN.get("memberTeams")) || "{}") || {};
    const cutoff = Date.now() - 60 * 24 * 3600 * 1000;   // forget teams silent > 60 days
    for (const [t, ts] of Object.entries(m)) if (ts > cutoff) set.add(t);
  } catch {}
  const excl = new Set((env.EXCLUDE_TEAMS || "1851899910").split(",").map(s => s.trim()).filter(Boolean));
  return [...set].filter(t => t && !excl.has(t));
}
async function learnTeam(env, team) {
  const excl = new Set((env.EXCLUDE_TEAMS || "1851899910").split(",").map(s => s.trim()));
  if (!team || excl.has(team)) return;
  let m = {};
  try { m = JSON.parse((await env.LASTSEEN.get("memberTeams")) || "{}") || {}; } catch {}
  m[team] = Date.now();
  await env.LASTSEEN.put("memberTeams", JSON.stringify(m));
}
function rcServer(env) {
  return (env.RC_SERVER_URL || "https://platform.ringcentral.com").replace(/\/+$/, "");
}

function parseCommand(text) {
  const low = (text || "").trim().toLowerCase();
  const m = low.match(/^\/(?:gr|generatereport)\b(.*)$/);
  if (!m) return null;
  let rest = m[1].trim();
  let delayMin = 0;
  const inM = rest.match(/^in\s+(\d+(?:\.\d+)?)\s*(m|min|mins|minute|minutes|h|hr|hrs|hour|hours|d|day|days)\b(.*)$/);
  if (inM) {
    const n = parseFloat(inM[1]), u = inM[2][0];
    delayMin = u === "m" ? n : u === "h" ? n * 60 : n * 1440;
    rest = inM[3].trim();
  }
  let lookbackH = 24;
  const lbM = rest.match(/^(\d+(?:\.\d+)?)\s*([hd])?/);
  if (lbM && lbM[1]) lookbackH = lbM[2] === "d" ? parseFloat(lbM[1]) * 24 : parseFloat(lbM[1]);
  return { delayMin, lookbackH };
}
function fmtDelay(min) {
  if (min < 60) return `${Math.round(min)} min`;
  const h = Math.floor(min / 60), m = Math.round(min % 60);
  return m ? `${h}h ${m}m` : `${h}h`;
}

// ── per-minute tick (poll + scheduler + subscription upkeep + daily) ─────────
async function tick(env) {
  if (rcEnabled(env)) {
    await ensureSubscription(env);
    for (const team of await getMemberTeams(env)) await pollTeam(env, team);
  }
  await fireDueScheduled(env);
  await maybeRunDaily(env);
}

function rcEnabled(env) {
  return !!env.RC_BOT_TOKEN && env.RC_ENABLED !== "off";
}

// Teams/channels that get the 10:00 IST daily: RingCentral teams unless
// RC_ENABLED="off", plus every Slack channel the bot is in when SLACK_DAILY="on".
async function dailyTargets(env) {
  const out = [];
  if (rcEnabled(env)) out.push(...(await getMemberTeams(env)));
  if (env.SLACK_BOT_TOKEN && env.SLACK_DAILY === "on") out.push(...(await slackMemberChannels(env)));
  return out;
}

// ── the 10:00 IST daily, run FROM the reliable every-minute tick ─────────────
// Three phases, each guarded by a KV flag so it runs exactly once per IST day:
//   A (>=10:00) send today's report to every member team.
//   B (>=10:20) read each team back; re-fire any that don't actually have it
//               (covers a cancelled/failed GitHub run — no silent per-team miss).
//   C (>=10:40) if a team is STILL missing, post a visible alert — a miss can
//               never again be silent (you stop being the monitor).
// Because it's driven by the per-minute cron, a skipped minute only delays a
// phase by <=1 min instead of losing the whole day.
async function maybeRunDaily(env) {
  const ist = new Date(Date.now() + 5.5 * 3600 * 1000);   // shift so UTC getters read IST
  const dow = ist.getUTCDay();                            // 0=Sun .. 6=Sat (IST)
  if (dow === 0 || dow === 6) return;                     // weekdays only
  const mins = ist.getUTCHours() * 60 + ist.getUTCMinutes();
  const date = ist.toISOString().slice(0, 10);            // YYYY-MM-DD (IST)
  const TTL = { expirationTtl: 2 * 24 * 3600 };

  // doup daily — 10:30 IST, weekdays, decoupled from DAILY_AT below so it runs on its own
  // schedule independent of the Ambassador's send time.
  const DOUP_AT = 10 * 60 + 30;                           // 10:30 IST
  if (env.DOUP_DAILY === "on" && mins >= DOUP_AT && !(await env.LASTSEEN.get(`doupsent:${date}`))) {
    await env.LASTSEEN.put(`doupsent:${date}`, String(Date.now()), TTL);   // set first: never double-send
    for (const ch of await dailyTargets(env)) {
      if (/^[CG]/.test(ch)) await dispatchDoup(env, 24, ch);
    }
  }

  const [dh, dm] = (env.DAILY_AT || "10:00").split(":").map(Number);
  const at = dh * 60 + (dm || 0);                         // send time, minutes after IST midnight
  if (mins < at) return;                                  // before send time

  // Phase A — send once, at/after 10:00
  if (!(await env.LASTSEEN.get(`dsent:${date}`))) {
    for (const team of await dailyTargets(env)) {
      await dispatch(env, 24, "scheduled daily (Cloudflare)", team);
    }
    await env.LASTSEEN.put(`dsent:${date}`, String(Date.now()), TTL);
    return;                                               // give reports time to generate
  }

  // Phase B — verify + retry once, at/after 10:20
  if (mins >= at + 20 && !(await env.LASTSEEN.get(`dverify:${date}`))) {
    for (const team of await dailyTargets(env)) {
      if (!(await teamHasReportToday(env, team, date))) {
        await dispatch(env, 24, "scheduled daily retry (Cloudflare)", team);
      }
    }
    await env.LASTSEEN.put(`dverify:${date}`, String(Date.now()), TTL);
    return;
  }

  // Phase C — alert on anything still missing, once, at/after 10:40
  if (mins >= at + 40 && !(await env.LASTSEEN.get(`dalert:${date}`))) {
    for (const team of await dailyTargets(env)) {
      if (!(await teamHasReportToday(env, team, date))) {
        await postToTeam(env, team,
          "⚠️ Today's automated 10:00 IST report couldn't be generated after a retry. " +
          "Flagging so it isn't a silent miss — send `/gr` to retry manually.");
      }
    }
    await env.LASTSEEN.put(`dalert:${date}`, String(Date.now()), TTL);
  }
}

// True if this team already has today's finished report (matches the posted header).
async function teamHasReportToday(env, team, date) {
  if (isSlack(team)) {
    try {
      const j = await slackApi(env, "conversations.history", { channel: team, limit: 15 }, "GET");
      return (j.messages || []).some(m => { const t = m.text || ""; return t.includes("Ambassador Error Report") && t.includes(date); });
    } catch { return false; }
  }
  try {
    const r = await fetch(`${rcServer(env)}/team-messaging/v1/chats/${team}/posts?recordCount=15`,
      { headers: { Authorization: `Bearer ${env.RC_BOT_TOKEN}` } });
    if (!r.ok) return false;
    const posts = (await r.json()).records || [];
    return posts.some(p => { const t = p.text || ""; return t.includes("Ambassador Error Report") && t.includes(date); });
  } catch { return false; }
}

// ── instant path: a post was pushed to us ───────────────────────────────────
async function handleWebhookEvent(env, post) {
  const team = String(post.groupId || "");
  const excl = new Set((env.EXCLUDE_TEAMS || "1851899910").split(",").map(s => s.trim()));
  if (!team || excl.has(team)) return;         // ignore the org-wide "Everyone" team
  await learnTeam(env, team);                  // any team we get events from = a member the bot serves
  await processCommandPost(env, { id: post.id, text: post.text, creationTime: post.creationTime }, team);
}

// ── de-duplicated command handling (shared by webhook + poll) ────────────────
async function processCommandPost(env, post, team) {
  const cmd = parseCommand(post.text);
  if (!cmd) return;
  const dkey = "done:" + post.id;
  if (await env.LASTSEEN.get(dkey)) return;                 // already handled by the other path
  await env.LASTSEEN.put(dkey, "1", { expirationTtl: 900 });
  if (cmd.delayMin > 0) {
    await scheduleReport(env, cmd, Date.parse(post.creationTime || "") || Date.now(), team);
    await postToTeam(env, team, `⏳ Scheduled — report in ~${fmtDelay(cmd.delayMin)} (window: last ${cmd.lookbackH}h).`);
  } else {
    const win = cmd.lookbackH === 24 ? "" : ` (last ${cmd.lookbackH}h)`;
    await postToTeam(env, team, `👀 Got it — generating your report${win} now, it'll be here in a few minutes…`);
    await dispatch(env, cmd.lookbackH, "/gr", team);
  }
}

async function pollTeam(env, team) {
  const r = await fetch(`${rcServer(env)}/team-messaging/v1/chats/${team}/posts?recordCount=10`,
    { headers: { Authorization: `Bearer ${env.RC_BOT_TOKEN}` } });
  if (!r.ok) return;
  const posts = (await r.json()).records || [];
  const key = `lastTs:${team}`;
  const lastTs = parseInt((await env.LASTSEEN.get(key)) || "0", 10);
  if (!lastTs) {
    let seed = 0;
    for (const p of posts) seed = Math.max(seed, Date.parse(p.creationTime || "") || 0);
    await env.LASTSEEN.put(key, String(seed || Date.now()));
    return;
  }
  let maxTs = lastTs;
  for (const p of posts) {
    const ct = Date.parse(p.creationTime || "") || 0;
    if (ct <= lastTs) continue;
    maxTs = Math.max(maxTs, ct);
    if (parseCommand(p.text)) await processCommandPost(env, p, team);
  }
  if (maxTs > lastTs) await env.LASTSEEN.put(key, String(maxTs));
}

// ── scheduled store (KV) ─────────────────────────────────────────────────────
async function scheduleReport(env, cmd, baseTs, team) {
  let list = [];
  try { list = JSON.parse((await env.LASTSEEN.get("scheduled")) || "[]") || []; } catch {}
  list.push({ fireAt: (baseTs || Date.now()) + cmd.delayMin * 60000, lookbackH: cmd.lookbackH, team });
  await env.LASTSEEN.put("scheduled", JSON.stringify(list));
}
async function fireDueScheduled(env) {
  let list;
  try { list = JSON.parse((await env.LASTSEEN.get("scheduled")) || "[]"); } catch { return; }
  if (!Array.isArray(list) || !list.length) return;
  const now = Date.now();
  const remaining = [];
  for (const s of list) {
    if (s.fireAt <= now) {
      await postToTeam(env, s.team, `▶️ Running your scheduled report now (window: last ${s.lookbackH}h).`);
      await dispatch(env, s.lookbackH, "scheduled /gr (Cloudflare)", s.team);
    } else remaining.push(s);
  }
  if (remaining.length !== list.length) await env.LASTSEEN.put("scheduled", JSON.stringify(remaining));
}

// ── RingCentral webhook subscription (create + auto-renew) ───────────────────
async function ensureSubscription(env) {
  const now = Date.now();
  let meta = null;
  try { meta = JSON.parse((await env.LASTSEEN.get("sub")) || "null"); } catch {}
  if (meta && meta.nextCheck && meta.nextCheck > now) return;   // still good / backing off

  const server = rcServer(env);
  const address = env.WEBHOOK_URL || "https://amb-daily-reporting.maddala-nitesh.workers.dev/";
  // Delete ANY existing subscriptions pointing at us, so we never accumulate duplicates.
  try {
    const list = await (await fetch(`${server}/restapi/v1.0/subscription`,
      { headers: { Authorization: `Bearer ${env.RC_BOT_TOKEN}` } })).json();
    for (const s of (list.records || [])) {
      if ((s.deliveryMode || {}).address === address) {
        await fetch(`${server}/restapi/v1.0/subscription/${s.id}`,
          { method: "DELETE", headers: { Authorization: `Bearer ${env.RC_BOT_TOKEN}` } });
      }
    }
  } catch {}
  const resp = await fetch(`${server}/restapi/v1.0/subscription`, {
    method: "POST",
    headers: { Authorization: `Bearer ${env.RC_BOT_TOKEN}`, "Content-Type": "application/json" },
    body: JSON.stringify({
      eventFilters: ["/restapi/v1.0/glip/posts"],
      deliveryMode: { transportType: "WebHook", address },
      expiresIn: 604800,
    }),
  });
  if (resp.ok) {
    const j = await resp.json();
    const exp = Date.parse(j.expirationTime || "") || (now + 6 * 24 * 3600 * 1000);
    await env.LASTSEEN.put("sub", JSON.stringify({ id: j.id, expiresAt: exp, nextCheck: exp - 24 * 3600 * 1000 }));
  } else {
    await env.LASTSEEN.put("sub", JSON.stringify({ id: null, error: (await resp.text()).slice(0, 160), nextCheck: now + 15 * 60 * 1000 }));
  }
}

// ── helpers ──────────────────────────────────────────────────────────────────
async function postToTeam(env, team, text) {
  if (isSlack(team)) {
    try { await slackApi(env, "chat.postMessage", { channel: team, text }); } catch {}
    return;
  }
  try {
    await fetch(`${rcServer(env)}/team-messaging/v1/chats/${team}/posts`, {
      method: "POST",
      headers: { Authorization: `Bearer ${env.RC_BOT_TOKEN}`, "Content-Type": "application/json" },
      body: JSON.stringify({ text }),
    });
  } catch {}
}
async function dispatch(env, hours, reason, groupId) {
  const token = env.GITHUB_TOKEN;
  if (!token) return false;
  const repo = env.GITHUB_REPO || "Nitesh-BE/amb-daily-reporting";
  const wf = env.GITHUB_WORKFLOW || "daily-report-bot.yml";
  const resp = await fetch(`https://api.github.com/repos/${repo}/actions/workflows/${wf}/dispatches`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${token}`,
      Accept: "application/vnd.github+json",
      "X-GitHub-Api-Version": "2022-11-28",
      "User-Agent": "amb-bot-worker",
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ ref: "main", inputs: {
      lookback_hours: String(Math.round(hours)),
      group_id: groupId || "",
      messenger: isSlack(groupId) ? "slack" : "ringcentral",
    } }),
  });
  return resp.ok;
}

// ── Slack ────────────────────────────────────────────────────────────────────
// Slack channel ids look like C0123ABCD / G0123ABCD; RingCentral team ids are numeric.
function isSlack(id) {
  return /^[CG][A-Z0-9]{6,}$/.test(String(id || ""));
}

async function slackApi(env, method, params, http = "POST") {
  const init = { method: http, headers: { Authorization: `Bearer ${env.SLACK_BOT_TOKEN}` } };
  let url = `https://slack.com/api/${method}`;
  if (http === "GET") url += "?" + new URLSearchParams(params);
  else { init.headers["Content-Type"] = "application/json; charset=utf-8"; init.body = JSON.stringify(params); }
  const j = await (await fetch(url, init)).json();
  if (!j.ok) throw new Error(`slack ${method}: ${j.error}`);
  return j;
}

// Every channel the bot has been /invite'd to.
async function slackMemberChannels(env) {
  try {
    const j = await slackApi(env, "users.conversations",
      { types: "public_channel,private_channel", exclude_archived: "true", limit: "200" }, "GET");
    return (j.channels || []).map(c => c.id);
  } catch { return []; }
}

// Constant-time-ish check of X-Slack-Signature (v0=HMAC_SHA256(secret, "v0:ts:body")).
async function verifySlack(env, request, body) {
  const ts = request.headers.get("X-Slack-Request-Timestamp") || "";
  const sig = request.headers.get("X-Slack-Signature") || "";
  if (!env.SLACK_SIGNING_SECRET || !ts || Math.abs(Date.now() / 1000 - Number(ts)) > 300) return false;
  const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(env.SLACK_SIGNING_SECRET),
    { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const mac = await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(`v0:${ts}:${body}`));
  const expected = "v0=" + [...new Uint8Array(mac)].map(b => b.toString(16).padStart(2, "0")).join("");
  if (expected.length !== sig.length) return false;
  let diff = 0;
  for (let i = 0; i < sig.length; i++) diff |= expected.charCodeAt(i) ^ sig.charCodeAt(i);
  return diff === 0;
}

// /gr [6h | 2d | in 10m] — must answer within 3s, so the GitHub dispatch runs after we reply.
async function handleSlackCommand(request, env, ctx) {
  const body = await request.text();
  if (!(await verifySlack(env, request, body))) return new Response("bad signature", { status: 401 });
  const form = new URLSearchParams(body);
  if (form.get("command") === "/mcp") return handleMcpCommand(form, env);
  if (form.get("command") === "/doup") return handleDoupCommand(form, env, ctx);
  const channel = form.get("channel_id") || "";
  const cmd = parseCommand(`/gr ${form.get("text") || ""}`);
  const reply = (text, inChannel = true) => new Response(
    JSON.stringify({ response_type: inChannel ? "in_channel" : "ephemeral", text }),
    { headers: { "Content-Type": "application/json" } });

  if (!channel.startsWith("C") && !channel.startsWith("G")) {
    return reply("Please run `/gr` in a channel (not a DM), after `/invite @AMB Daily Reporting`.", false);
  }
  if (!(await slackMemberChannels(env)).includes(channel)) {
    return reply("I'm not in this channel yet — run `/invite @AMB Daily Reporting` first, then `/gr` again.", false);
  }
  if (cmd.delayMin > 0) {
    await scheduleReport(env, cmd, Date.now(), channel);
    return reply(`⏳ Scheduled — report in ~${fmtDelay(cmd.delayMin)} (window: last ${cmd.lookbackH}h).`);
  }
  ctx.waitUntil(dispatch(env, cmd.lookbackH, "/gr (Slack)", channel));
  const win = cmd.lookbackH === 24 ? "" : ` (last ${cmd.lookbackH}h)`;
  return reply(`👀 Got it — generating your report${win} now, it'll be here in a few minutes…`);
}


// /doup [6h | 2d] — downloads/email/schedules (Coralogix) + uploads (DB) usage analysis.
// No "in Xm" scheduling (unlike /gr) — on-demand only, same channel-membership rules as /gr.
async function handleDoupCommand(form, env, ctx) {
  const channel = form.get("channel_id") || "";
  const cmd = parseCommand(`/gr ${form.get("text") || ""}`);   // reuses /gr's lookback-window parsing
  const reply = (text, inChannel = true) => new Response(
    JSON.stringify({ response_type: inChannel ? "in_channel" : "ephemeral", text }),
    { headers: { "Content-Type": "application/json" } });

  if (!channel.startsWith("C") && !channel.startsWith("G")) {
    return reply("Please run `/doup` in a channel (not a DM), after `/invite @AMB Daily Reporting`.", false);
  }
  if (!(await slackMemberChannels(env)).includes(channel)) {
    return reply("I'm not in this channel yet — run `/invite @AMB Daily Reporting` first, then `/doup` again.", false);
  }
  if (cmd.delayMin > 0) {
    return reply("`/doup` doesn't support `in Xm` scheduling yet — drop that and try again, e.g. `/doup 6h`.", false);
  }
  ctx.waitUntil(dispatchDoup(env, cmd.lookbackH, channel));
  const win = cmd.lookbackH === 24 ? "" : ` (last ${cmd.lookbackH}h)`;
  return reply(`👀 Got it — analysing doup downloads/email/schedules/uploads${win} now, it'll be here in a few minutes…`);
}

async function dispatchDoup(env, hours, channel) {
  if (!env.GITHUB_TOKEN) return false;
  const repo = env.GITHUB_REPO || "Nitesh-BE/amb-daily-reporting";
  const resp = await fetch(`https://api.github.com/repos/${repo}/actions/workflows/doup-report.yml/dispatches`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${env.GITHUB_TOKEN}`,
      Accept: "application/vnd.github+json",
      "X-GitHub-Api-Version": "2022-11-28",
      "User-Agent": "amb-bot-worker",
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ ref: "main", inputs: { lookback_hours: String(Math.round(hours)), channel } }),
  });
  return resp.ok;
}

// ── ReportPulse MCP usage report: button → form → GitHub workflow ───────────
// Everything here is locked to MCP_CHANNEL (#amb-daily-report). The Ambassador
// /gr command and the 10:00 IST daily above are untouched.
const MCP_FIRST_DAY = "2026-08-01";               // the MCP service logs nothing earlier
const MCP_BN_FROM = "2026-09-25";                 // business numbers appear on the auth line from this day
const MCP_PRESETS = [
  ["yesterday", "Yesterday"], ["last7", "Last 7 days"], ["last30", "Last 30 days"],
  ["mtd", "Month to date"], ["launch", "Since launch"], ["custom", "Custom dates"],
];
const mcpChannel = env => env.MCP_CHANNEL || "C0C6XSPQP8W";
const slackJson = obj => new Response(JSON.stringify(obj), { headers: { "Content-Type": "application/json" } });

function mcpModal(channel, preset = "last7") {
  const opt = ([v, t]) => ({ text: { type: "plain_text", text: t }, value: v });
  const ids = (block, label, ph) => ({
    type: "input", block_id: block, optional: true, label: { type: "plain_text", text: label },
    element: { type: "plain_text_input", action_id: "v", placeholder: { type: "plain_text", text: ph } },
  });
  return {
    type: "modal", callback_id: "mcp_form", private_metadata: JSON.stringify({ channel }),
    title: { type: "plain_text", text: "MCP usage report" },
    submit: { type: "plain_text", text: "Generate" }, close: { type: "plain_text", text: "Cancel" },
    blocks: [
      { type: "section", text: { type: "mrkdwn", text: "ReportPulse MCP usage by account and user, in the dashboard format. Leave a field blank for *all*." } },
      // dispatch_action: picking a time frame re-renders the form, so From/To exist only for "Custom dates"
      { type: "input", block_id: "tf", dispatch_action: true, label: { type: "plain_text", text: "Time frame" },
        hint: { type: "plain_text", text: mcpHint(preset) },
        element: { type: "static_select", action_id: "v", options: MCP_PRESETS.map(opt),
          initial_option: opt(MCP_PRESETS.find(x => x[0] === preset) || MCP_PRESETS[1]) } },
      ...(preset === "custom" ? [
        { type: "input", block_id: "from", label: { type: "plain_text", text: "From (UTC)" }, element: { type: "datepicker", action_id: "v" } },
        { type: "input", block_id: "to", label: { type: "plain_text", text: "To (UTC)" }, element: { type: "datepicker", action_id: "v" } },
      ] : []),
      ids("biz", "Business IDs (account)", "Blank = all accounts · e.g. 950782, 261968"),
      ids("bn", "Business numbers (location)", "Blank = all locations · e.g. 179146449863746"),
      ids("users", "User IDs", "Blank = all users · e.g. 163662, 1038201"),
      { type: "input", block_id: "opts", optional: true, label: { type: "plain_text", text: "Slack message" },
        element: { type: "checkboxes", action_id: "v", options: [
          { text: { type: "plain_text", text: "List the top 5 users (masked emails) in the message" }, value: "top_users" }] } },
      { type: "context", elements: [{ type: "mrkdwn", text: "Posts in <#" + channel + "> in a few minutes (Since launch can take up to ~30 min the first time). Internal use only — masked emails and business ids identify customers." }] },
    ],
  };
}

async function openMcpModal(env, triggerId, channel) {
  await slackApi(env, "views.open", { trigger_id: triggerId, view: mcpModal(channel) });
}

// /mcp → open the form (only inside the MCP channel)
async function handleMcpCommand(form, env) {
  const channel = form.get("channel_id") || "";
  if (channel !== mcpChannel(env)) {
    return slackJson({ response_type: "ephemeral", text: "MCP usage reports can only be requested in <#" + mcpChannel(env) + ">." });
  }
  try { await openMcpModal(env, form.get("trigger_id"), channel); }
  catch (e) { return slackJson({ response_type: "ephemeral", text: "Couldn't open the form: " + e.message }); }
  return new Response("", { status: 200 });
}

// Button clicks and form submissions (Slack posts form-encoded `payload=<json>`)
async function handleSlackInteract(request, env, ctx) {
  const body = await request.text();
  if (!(await verifySlack(env, request, body))) return new Response("bad signature", { status: 401 });
  let p; try { p = JSON.parse(new URLSearchParams(body).get("payload") || "{}"); } catch { return new Response("bad payload", { status: 400 }); }

  if (p.type === "block_actions") {
    const act = (p.actions || [])[0] || {};
    // Login alerter buttons: handled by its own Worker (login-alerter/cloudflare), not here
    if (String(act.action_id || "").startsWith("login_")) {
      try { await env.LOGIN_ALERTER.fetch("https://login-alerter/interact", { method: "POST", body: JSON.stringify(p) }); } catch {}
      return new Response("", { status: 200 });
    }
    const channel = (p.channel || {}).id || (p.container || {}).channel_id || "";
    if (act.action_id === "mcp_open" && channel === mcpChannel(env)) {
      try { await openMcpModal(env, p.trigger_id, channel); } catch {}
    } else if ((p.view || {}).callback_id === "mcp_form" && act.block_id === "tf") {
      // time frame changed inside the form: show/hide the date pickers (other typed values are kept by block_id)
      let meta = {}; try { meta = JSON.parse(p.view.private_metadata || "{}"); } catch {}
      const preset = (act.selected_option || {}).value || "last7";
      try { await slackApi(env, "views.update", { view_id: p.view.id, hash: p.view.hash, view: mcpModal(meta.channel || mcpChannel(env), preset) }); } catch {}
    }
    return new Response("", { status: 200 });
  }

  if (p.type === "view_submission" && (p.view || {}).callback_id === "mcp_form") {
    const v = (p.view.state || {}).values || {};
    const get = b => ((v[b] || {}).v) || {};
    let meta = {}; try { meta = JSON.parse(p.view.private_metadata || "{}"); } catch {}
    const channel = meta.channel === mcpChannel(env) ? meta.channel : mcpChannel(env);
    const preset = (get("tf").selected_option || {}).value || "last7";
    const win = mcpWindow(preset, get("from").selected_date, get("to").selected_date);
    const errors = {};
    if (win.error) errors[win.block] = win.error;
    const biz = cleanIds(get("biz").value, "biz"), bn = cleanIds(get("bn").value, "bn"), users = cleanIds(get("users").value, "user");
    if (biz.error) errors.biz = biz.error;
    if (bn.error) errors.bn = bn.error;
    if (users.error) errors.users = users.error;
    // cross-field checks
    if (!bn.error && bn.ids && !win.error && win.end < MCP_BN_FROM)
      errors.bn = `Business numbers are only logged from ${MCP_BN_FROM}; pick a time frame that reaches past that date, or clear this field.`;
    const dup = (a, b) => a.ids && b.ids && a.ids.split(",").find(x => b.ids.split(",").includes(x));
    const d1 = dup(biz, bn), d2 = dup(biz, users), d3 = dup(bn, users);
    if (d1 && !errors.bn) errors.bn = `${d1} is also in Business IDs — keep each id in one field.`;
    if (d2 && !errors.users) errors.users = `${d2} is also in Business IDs — keep each id in one field.`;
    if (d3 && !errors.users) errors.users = `${d3} is also in Business numbers — keep each id in one field.`;
    if (Object.keys(errors).length) return slackJson({ response_action: "errors", errors });

    const topUsers = (get("opts").selected_options || []).some(o => o.value === "top_users") ? "5" : "0";
    const user = (p.user || {}).id || "";
    const part = (x, one, many) => x.ids ? (x.ids.split(",").length === 1 ? one + " " : many + " ") + x.ids.replace(/,/g, ", ") : "all " + many;
    const scope = [part(biz, "business id", "business ids"), part(bn, "business number", "business numbers"), part(users, "user", "users")].join(" · ");
    const range = win.start === win.end ? win.start : `${win.start} → ${win.end}`;
    ctx.waitUntil((async () => {
      const ok = await dispatchMcp(env, { start: win.start, end: win.end, label: win.label, biz: biz.ids, bn: bn.ids, users: users.ids,
        top_users: topUsers, requester: user, channel });
      await postToTeam(env, channel, ok
        ? `⏳ <@${user}> requested an *MCP usage report* — ${win.label} (${range}, UTC) · ${scope}. It'll appear here in a few minutes…`
        : `❌ <@${user}> couldn't start the MCP usage report (GitHub dispatch failed). Please try again.`);
    })());
    return new Response("", { status: 200 });          // closes the form
  }
  return new Response("", { status: 200 });
}

// Time frame → UTC dates. Complete days for the rolling windows; "to date" windows include today (partial).
function mcpWindow(preset, from, to) {
  const iso = d => d.toISOString().slice(0, 10);
  const now = new Date(), today = iso(now);
  const daysAgo = n => iso(new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate() - n)));
  const label = (MCP_PRESETS.find(x => x[0] === preset) || [0, "Custom dates"])[1];
  if (preset === "yesterday") return { start: daysAgo(1), end: daysAgo(1), label };
  if (preset === "last7") return { start: daysAgo(7), end: daysAgo(1), label };
  if (preset === "last30") return { start: daysAgo(30), end: daysAgo(1), label };
  if (preset === "mtd") return { start: today.slice(0, 8) + "01", end: today, label };
  if (preset === "launch") return { start: MCP_FIRST_DAY, end: today, label };
  if (!from) return { error: "Pick a start date (or choose a preset time frame).", block: "from" };
  if (!to) return { error: "Pick an end date.", block: "to" };
  if (to < from) return { error: "The end date is before the start date.", block: "to" };
  if (to > today) return { error: "The end date can't be in the future.", block: "to" };
  if (to < MCP_FIRST_DAY) return { error: "The MCP has no logs before " + MCP_FIRST_DAY + ".", block: "to" };
  return { start: from < MCP_FIRST_DAY ? MCP_FIRST_DAY : from, end: to, label: "Custom dates" };
}

// Typed id lists. Business id and user id are Integers (≤ 2,147,483,647); a business number is a Long
// (10–19 digits). Blank or "all" → "" (= all). A value that fits the other kind gets a pointer to the right field.
const INT_MAX = 2147483647n, LONG_MAX = 9223372036854775807n;
function cleanIds(text, kind) {
  const t = (text || "").trim();
  if (!t || t.toLowerCase() === "all") return { ids: "" };
  const parts = t.split(/[\s,;]+/).filter(Boolean);
  if (parts.length > 200) return { error: "Too many ids (max 200). Leave blank for all." };
  for (const x of parts) {
    if (!/^\d+$/.test(x)) return { error: `"${x.slice(0, 30)}" isn't a number. Use numbers separated by commas, or leave blank for all.` };
    const n = BigInt(x);
    if (kind === "bn") {
      if (x.length < 10) return { error: `${x} looks like a business id (short) — put it in Business IDs. Business numbers are long ids like 179146449863746.` };
      if (n > LONG_MAX) return { error: `${x} is too large for a business number.` };
    } else if (n > INT_MAX) {
      return { error: kind === "biz"
        ? `${x} looks like a business number (long) — put it in Business numbers. Business IDs are short ids like 950782.`
        : `${x} is too large for a user id.` };
    }
  }
  return { ids: [...new Set(parts.map(x => BigInt(x).toString()))].join(",") };
}

// The exact UTC dates a time frame resolves to, shown under the selector.
function mcpHint(preset) {
  if (preset === "custom") return "Pick the first and last day below (UTC, both included).";
  const w = mcpWindow(preset);
  const f = d => { const [y, m, dd] = d.split("-"); return `${["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"][+m - 1]} ${+dd}, ${y}`; };
  return (w.start === w.end ? f(w.start) : `${f(w.start)} → ${f(w.end)}`) + " (UTC)" +
    (w.end === new Date().toISOString().slice(0, 10) ? " · today is still being logged" : "");
}

async function dispatchMcp(env, inputs) {
  if (!env.GITHUB_TOKEN) return false;
  const repo = env.GITHUB_REPO || "Nitesh-BE/amb-daily-reporting";
  const resp = await fetch(`https://api.github.com/repos/${repo}/actions/workflows/mcp-report.yml/dispatches`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${env.GITHUB_TOKEN}`, Accept: "application/vnd.github+json",
      "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "amb-bot-worker", "Content-Type": "application/json",
    },
    body: JSON.stringify({ ref: "main", inputs }),
  });
  return resp.ok;
}

// ── Login alerter ────────────────────────────────────────────────────────────
// Starts the Login Alerter workflow with this Worker's GitHub token. Not reachable from the internet:
// a named export can only be called through a service binding (login-alerter/cloudflare/wrangler.toml).
export const LoginRuns = {
  async fetch(request, env) {
    if (!env.GITHUB_TOKEN) return new Response("", { status: 503 });
    const { since, last, requester } = await request.json();
    const inputs = Object.fromEntries(Object.entries({ since, last, requester }).filter(([, v]) => v).map(([k, v]) => [k, String(v)]));
    const repo = env.GITHUB_REPO || "Nitesh-BE/amb-daily-reporting";
    const resp = await fetch(`https://api.github.com/repos/${repo}/actions/workflows/login-alerter.yml/dispatches`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${env.GITHUB_TOKEN}`, Accept: "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "amb-bot-worker", "Content-Type": "application/json",
      },
      body: JSON.stringify({ ref: "main", inputs }),
    });
    return new Response(null, { status: resp.status });
  },
};
