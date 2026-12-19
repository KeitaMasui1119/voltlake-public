import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import {
  NON_DISPATCH_CRONS,
  SCRAPE_CRONS,
  WORKFLOW_BY_CRON,
  createWorker,
  dispatchWorkflow,
} from "../src/index.js";

const TOKEN = "github_pat_SECRET_VALUE";
const JMA_WORKFLOW = "jma-forecast.yml";
const JEPX_WORKFLOW = "jepx-pipeline.yml";

const ENV = {
  GITHUB_REPO: "KeitaMasui1119/voltlake-public",
  REF: "main",
  GITHUB_TOKEN: TOKEN,
};

// The scheduled handler with the JMA scrape replaced: the real one pauses a
// second between offices. scrape.test.js covers the scrape itself.
const worker = createWorker({ scrape: async () => [] });

/** A fetch stand-in that records its call and answers with `status`/`body`. */
function fakeFetch(status, body = "") {
  const calls = [];
  const fetchImpl = async (url, init) => {
    calls.push({ url, init });
    // A 204 may not carry a body, not even an empty string.
    return new Response(status === 204 ? null : body, { status });
  };
  return { calls, fetchImpl };
}

/** Run the scheduled handler for `cron` with `fetch` replaced by a fake. */
let lastCalls = [];
async function runScheduled(cron, status = 204) {
  const { calls, fetchImpl } = fakeFetch(status);
  lastCalls = calls;
  const originalFetch = globalThis.fetch;
  globalThis.fetch = fetchImpl;
  try {
    await worker.scheduled({ cron }, ENV, {});
  } finally {
    globalThis.fetch = originalFetch;
  }
  return calls;
}

/** The crons declared in wrangler.jsonc (a JSONC file: strip whole-line comments). */
function configuredCrons() {
  const raw = readFileSync(
    new URL("../wrangler.jsonc", import.meta.url),
    "utf8",
  );
  const config = JSON.parse(raw.replace(/^\s*\/\/.*$/gm, ""));
  return config.triggers.crons;
}

test("posts the dispatch to the workflow's dispatches endpoint", async () => {
  const { calls, fetchImpl } = fakeFetch(204);

  await dispatchWorkflow(ENV, JMA_WORKFLOW, fetchImpl);

  assert.equal(calls.length, 1);
  assert.equal(
    calls[0].url,
    "https://api.github.com/repos/KeitaMasui1119/voltlake-public/actions/workflows/jma-forecast.yml/dispatches",
  );
  assert.equal(calls[0].init.method, "POST");
  assert.deepEqual(JSON.parse(calls[0].init.body), { ref: "main" });
});

test("sends the headers GitHub requires", async () => {
  const { calls, fetchImpl } = fakeFetch(204);

  await dispatchWorkflow(ENV, JMA_WORKFLOW, fetchImpl);

  const headers = calls[0].init.headers;
  assert.equal(headers.Authorization, `Bearer ${TOKEN}`);
  assert.equal(headers.Accept, "application/vnd.github+json");
  assert.equal(headers["X-GitHub-Api-Version"], "2022-11-28");
  // GitHub rejects a request that carries no User-Agent.
  assert.ok(headers["User-Agent"]);
});

test("a rejected token fails the invocation without echoing the token", async () => {
  const { fetchImpl } = fakeFetch(401, '{"message":"Bad credentials"}');

  await assert.rejects(
    dispatchWorkflow(ENV, JMA_WORKFLOW, fetchImpl),
    (error) => {
      assert.match(error.message, /401/);
      assert.match(error.message, /Bad credentials/);
      assert.ok(!error.message.includes(TOKEN));
      return true;
    },
  );
});

test("a missing workflow fails the invocation", async () => {
  const { fetchImpl } = fakeFetch(404, '{"message":"Not Found"}');

  await assert.rejects(dispatchWorkflow(ENV, JMA_WORKFLOW, fetchImpl), /404/);
});

test("a long error body is truncated", async () => {
  const { fetchImpl } = fakeFetch(500, "x".repeat(5000));

  await assert.rejects(
    dispatchWorkflow(ENV, JMA_WORKFLOW, fetchImpl),
    (error) => {
      assert.ok(error.message.length < 600);
      return true;
    },
  );
});

test("a missing token fails before any request is made", async () => {
  const { calls, fetchImpl } = fakeFetch(204);

  await assert.rejects(
    dispatchWorkflow(
      { ...ENV, GITHUB_TOKEN: undefined },
      JMA_WORKFLOW,
      fetchImpl,
    ),
    /GITHUB_TOKEN/,
  );
  assert.equal(calls.length, 0);
});

test("a network failure fails the invocation", async () => {
  const fetchImpl = async () => {
    throw new TypeError("fetch failed");
  };

  await assert.rejects(
    dispatchWorkflow(ENV, JMA_WORKFLOW, fetchImpl),
    /fetch failed/,
  );
});

test("the JMA cron dispatches the JMA forecast workflow when the scrape reports nothing", async () => {
  const jmaCron = configuredCrons().find(
    (cron) => WORKFLOW_BY_CRON[cron] === JMA_WORKFLOW,
  );
  assert.ok(jmaCron, "no cron in wrangler.jsonc maps to the JMA workflow");

  // The module-level worker's scrape reports no office, which counts as a
  // failure: the dispatch goes out and the invocation fails.
  await assert.rejects(runScheduled(jmaCron), /no office/);
  const calls = lastCalls;

  assert.equal(calls.length, 1);
  assert.match(calls[0].url, /\/workflows\/jma-forecast\.yml\/dispatches$/);
});

test("the JEPX cron dispatches the JEPX pipeline workflow", async () => {
  const jepxCron = configuredCrons().find(
    (cron) => WORKFLOW_BY_CRON[cron] === JEPX_WORKFLOW,
  );
  assert.ok(jepxCron, "no cron in wrangler.jsonc maps to the JEPX workflow");

  const calls = await runScheduled(jepxCron);

  assert.equal(calls.length, 1);
  assert.match(calls[0].url, /\/workflows\/jepx-pipeline\.yml\/dispatches$/);
});

test("an unknown cron dispatches nothing and fails the invocation", async () => {
  const { calls, fetchImpl } = fakeFetch(204);
  const originalFetch = globalThis.fetch;
  globalThis.fetch = fetchImpl;
  try {
    await assert.rejects(
      worker.scheduled({ cron: "1 2 3 4 5" }, ENV, {}),
      /1 2 3 4 5/,
    );
  } finally {
    globalThis.fetch = originalFetch;
  }

  assert.equal(calls.length, 0);
});

test("every cron in wrangler.jsonc maps to a workflow or a non-dispatch job, and every mapping is scheduled", () => {
  const configured = [...configuredCrons()].sort();
  const mapped = [
    ...Object.keys(WORKFLOW_BY_CRON),
    ...NON_DISPATCH_CRONS,
  ].sort();

  assert.deepEqual(configured, mapped);
});

test("no cron both dispatches and runs a non-dispatch job", () => {
  for (const cron of NON_DISPATCH_CRONS) {
    assert.equal(WORKFLOW_BY_CRON[cron], undefined, cron);
  }
});

test("the JEPX cron stays out of the JMA collection windows", () => {
  // The raw ingestion log is shared and has no locking, so a JEPX run must not
  // overlap :10-:59 of the hours the JMA workflow collects in (JST).
  const JMA_HOURS_JST = [5, 6, 11, 12, 17, 18];
  const jepxCron = Object.keys(WORKFLOW_BY_CRON).find(
    (cron) => WORKFLOW_BY_CRON[cron] === JEPX_WORKFLOW,
  );
  assert.ok(jepxCron);

  const [minutes, hours] = jepxCron
    .split(" ")
    .map((field) => field.split(",").map(Number));
  for (const hourUtc of hours) {
    const hourJst = (hourUtc + 9) % 24;
    for (const minute of minutes) {
      const overlaps = JMA_HOURS_JST.includes(hourJst) && minute >= 10;
      assert.ok(!overlaps, `${hourJst}:${minute} JST overlaps a JMA window`);
    }
  }
});

/** Run the scheduled handler with `scrape` and record the order of events. */
async function runWithScrape(cron, scrape) {
  const events = [];
  const handler = createWorker({
    scrape: async (env) => {
      events.push("scrape");
      return scrape(env);
    },
  });
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async () => {
    events.push("dispatch");
    return new Response(null, { status: 204 });
  };
  let error = null;
  try {
    await handler.scheduled({ cron }, ENV, {});
  } catch (caught) {
    error = caught;
  } finally {
    globalThis.fetch = originalFetch;
  }
  return { events, error };
}

const JMA_CRON = "5,15,25,35,45,55 20,2,8 * * *";

test("the JMA cron that saves every office dispatches nothing", async () => {
  const { events, error } = await runWithScrape(JMA_CRON, async () => [
    { officeCode: "130000", status: "saved" },
    { officeCode: "270000", status: "skipped" },
  ]);

  assert.equal(error, null);
  assert.deepEqual(events, ["scrape"]);
});

test("a scrape that reports no office dispatches, then fails the invocation", async () => {
  const { events, error } = await runWithScrape(JMA_CRON, async () => []);

  assert.deepEqual(events, ["scrape", "dispatch"]);
  assert.match(error.message, /no office/);
});

test("the JEPX cron does not scrape", async () => {
  const { events } = await runWithScrape("20 4,12 * * *", async () => []);

  assert.deepEqual(events, ["dispatch"]);
});

test("a failed office still dispatches, then fails the invocation", async () => {
  const { events, error } = await runWithScrape(JMA_CRON, async () => [
    { officeCode: "130000", status: "saved" },
    { officeCode: "270000", status: "failed", error: "HTTP 503" },
  ]);

  assert.deepEqual(events, ["scrape", "dispatch"]);
  assert.match(error.message, /270000/);
  assert.match(error.message, /HTTP 503/);
});

test("a scrape that throws still dispatches, then rethrows", async () => {
  const { events, error } = await runWithScrape(JMA_CRON, async () => {
    throw new Error("the RAW_BUCKET R2 binding is not configured");
  });

  assert.deepEqual(events, ["scrape", "dispatch"]);
  assert.match(error.message, /RAW_BUCKET/);
});

test("every scraping cron is also a dispatching cron", () => {
  for (const cron of SCRAPE_CRONS) {
    assert.ok(cron in WORKFLOW_BY_CRON, `${cron} is not in WORKFLOW_BY_CRON`);
  }
});

test("wrangler.jsonc binds the dev bucket as RAW_BUCKET", () => {
  const raw = readFileSync(
    new URL("../wrangler.jsonc", import.meta.url),
    "utf8",
  );
  const config = JSON.parse(raw.replace(/^\s*\/\/.*$/gm, ""));

  assert.deepEqual(config.r2_buckets, [
    { binding: "RAW_BUCKET", bucket_name: "jp-power-grid-dev" },
  ]);
});
