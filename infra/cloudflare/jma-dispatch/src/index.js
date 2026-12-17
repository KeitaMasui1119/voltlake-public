// Calls a workflow's workflow_dispatch on a Cloudflare Cron Trigger: the JMA
// forecast collection and the JEPX pipeline.
//
// GitHub's own `schedule` drops or delays most runs. The JMA API keeps no
// archive, so an issuance that is not collected is lost for good (issues #173
// and #178); the JEPX pipeline ran once a day and 22-160 minutes late, so its
// tables were never refreshed twice a day. A dispatch is not throttled the way
// a schedule is. See infra/cloudflare/jma-dispatch/README.md and
// docs/design/jepx-dispatch-worker.md.

import { scrapeJmaForecast } from "./scrape.js";

const GITHUB_API_VERSION = "2022-11-28";
const USER_AGENT = "voltlake-jma-dispatch";
// Keeps an error body (and the failure it is logged as) short.
const MAX_ERROR_BODY_CHARS = 300;

/**
 * Which workflow each cron in wrangler.jsonc starts. The keys must match the
 * `crons` there exactly (the tests compare the two): Cloudflare hands the
 * firing cron's string to `scheduled()`.
 */
export const WORKFLOW_BY_CRON = {
  // Every ten minutes for the hour after each JMA issuance (05:00 / 11:00 /
  // 17:00 JST).
  "5,15,25,35,45,55 20,2,8 * * *": "jma-forecast.yml",
  // 13:20 and 21:20 JST. One slot, no retries: unlike a JMA re-run, a second
  // JEPX run is not skipped as unchanged, it runs the whole pipeline again. It
  // stays out of JMA's :10-:59 windows because the ingestion log is shared.
  "20 4,12 * * *": "jepx-pipeline.yml",
};

/**
 * The crons that first save the JMA forecast to R2 from the Worker itself
 * (docs/design/jma-worker-raw-scrape.md), then dispatch the workflow as before.
 * The scrape goes first so the workflow finds the manifest up to date and skips.
 * Every key must also be a key of WORKFLOW_BY_CRON.
 */
export const SCRAPE_CRONS = new Set(["5,15,25,35,45,55 20,2,8 * * *"]);

/**
 * Ask GitHub to run the workflow once.
 *
 * Throws on anything but 204, so the invocation shows as failed in Cloudflare's
 * logs. The message names the status and the start of GitHub's answer, never
 * the token. There is no retry: the next cron slot is a fixed interval away.
 *
 * @param {{GITHUB_REPO: string, REF: string, GITHUB_TOKEN?: string}} env
 * @param {string} workflow the workflow file name, e.g. "jma-forecast.yml"
 * @param {typeof fetch} [fetchImpl] replaced in tests
 */
export async function dispatchWorkflow(env, workflow, fetchImpl = fetch) {
  if (!env.GITHUB_TOKEN) {
    // Without this, the call below goes out unauthenticated and fails as a
    // confusing 404/401 instead of naming the secret that was never set.
    throw new Error(
      "GITHUB_TOKEN is not set; run `wrangler secret put GITHUB_TOKEN`",
    );
  }

  const url = `https://api.github.com/repos/${env.GITHUB_REPO}/actions/workflows/${workflow}/dispatches`;
  const response = await fetchImpl(url, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${env.GITHUB_TOKEN}`,
      Accept: "application/vnd.github+json",
      "X-GitHub-Api-Version": GITHUB_API_VERSION,
      // GitHub rejects a request that carries no User-Agent.
      "User-Agent": USER_AGENT,
    },
    body: JSON.stringify({ ref: env.REF }),
  });

  if (response.status !== 204) {
    const body = (await response.text()).slice(0, MAX_ERROR_BODY_CHARS);
    throw new Error(
      `workflow_dispatch of ${workflow} failed: HTTP ${response.status} ${body}`,
    );
  }
}

/**
 * @param {{scrape?: typeof scrapeJmaForecast}} [deps] replaced in tests, which
 *   would otherwise wait out the pause between offices
 */
export function createWorker({ scrape = scrapeJmaForecast } = {}) {
  return {
    async scheduled(controller, env, ctx) {
      const workflow = WORKFLOW_BY_CRON[controller.cron];
      if (!workflow) {
        // A cron added to wrangler.jsonc but not to the table above. Starting
        // some default workflow instead would run the wrong pipeline silently.
        throw new Error(
          `no workflow is mapped to cron "${controller.cron}"; add it to WORKFLOW_BY_CRON`,
        );
      }
      // The scrape never throws for one office; it reports. The dispatch goes
      // out only when the scrape did not cover every office (an office failed,
      // the scrape threw, or it reported nothing), so the Actions scraper
      // covers for it, and the failure is raised afterwards so the invocation
      // shows red in the logs. When every office was saved or unchanged, the
      // dispatched run would only find the manifest current and skip, at about
      // a billed Actions minute each: 18 a day, about 540 minutes a month
      // (2026-12). The workflow's own sparse `schedule` stays as the backup.
      if (SCRAPE_CRONS.has(controller.cron)) {
        let scrapeFailure = null;
        try {
          const results = await scrape(env);
          const failed = results.filter((result) => result.status === "failed");
          if (failed.length > 0) {
            scrapeFailure = new Error(
              `JMA scrape failed for ${failed.length} office(s): ` +
                failed.map((r) => `${r.officeCode} (${r.error})`).join("; "),
            );
          } else if (results.length === 0) {
            scrapeFailure = new Error("JMA scrape reported no office");
          }
        } catch (error) {
          scrapeFailure = error;
        }
        if (!scrapeFailure) return;
        await dispatchWorkflow(env, workflow);
        throw scrapeFailure;
      }
      await dispatchWorkflow(env, workflow);
    },
  };
}

export default createWorker();
