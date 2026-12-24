// Starts the "Login Alerter" GitHub workflow. All the logic is in login-alerter/alert.py.
export default {
  async scheduled(_event, env) {
    if (!env.GITHUB_TOKEN) throw new Error("GITHUB_TOKEN is not set");
    const url = `https://api.github.com/repos/${env.GITHUB_REPO}/actions/workflows/login-alerter.yml/dispatches`;
    let last = "";
    for (let attempt = 0; attempt < 3; attempt++) {
      if (attempt) await new Promise(r => setTimeout(r, 5000));
      try {
        const res = await fetch(url, {
          method: "POST",
          headers: {
            Authorization: `Bearer ${env.GITHUB_TOKEN}`,
            Accept: "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "login-alerter-timer",
          },
          body: JSON.stringify({ ref: "main" }),
        });
        if (res.ok) return;
        last = `HTTP ${res.status}`;
        if ([401, 403, 404, 422].includes(res.status)) break;   // bad token or setup: retrying cannot help
      } catch (e) {
        last = e.name;
      }
    }
    throw new Error(`could not start the workflow: ${last}`);    // shows as a failed cron run in Cloudflare
  },
};
