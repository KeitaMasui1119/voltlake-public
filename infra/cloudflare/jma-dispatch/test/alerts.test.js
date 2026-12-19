// Worker errors posted to Slack (layer 3 of the failure notices): a refused
// dispatch, a failed JMA scrape in the last slot of its window, and the
// freshness check failing. index.test.js covers the dispatch itself.

import assert from "node:assert/strict";
import { test } from "node:test";

import { FRESHNESS_CRON } from "../src/freshness.js";
import { createWorker, isLastJmaSlot } from "../src/index.js";
import { postToSlack } from "../src/slack.js";

const SLACK_URL = "https://hooks.slack.com/services/T000/B000/SECRET";
const JMA_CRON = "5,15,25,35,45,55 20,2,8 * * *";
const JEPX_CRON = "20 4,12 * * *";
const ENV = {
  GITHUB_REPO: "KeitaMasui1119/voltlake-public",
  REF: "main",
  GITHUB_TOKEN: "github_pat_SECRET_VALUE",
  SLACK_WEBHOOK_URL: SLACK_URL,
};
// 2026-12-19 02:55 and 02:15 UTC: the last and an early JMA slot of the 11:00 JST window.
const LAST_SLOT = Date.UTC(2026, 11, 19, 2, 55);
const EARLY_SLOT = Date.UTC(2026, 11, 19, 2, 15);

/**
 * Run the scheduled handler with fetch faked: GitHub answers `githubStatus`,
 * Slack answers `slackStatus`. Returns the Slack posts and the thrown error.
 */
async function run(worker, controller, { env = ENV, githubStatus = 204, slackStatus = 200 } = {}) {
  const slackPosts = [];
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    if (String(url).startsWith("https://hooks.slack.com/")) {
      slackPosts.push(JSON.parse(init.body).text);
      return new Response(slackStatus === 200 ? "ok" : "invalid_token", { status: slackStatus });
    }
    return new Response(githubStatus === 204 ? null : "Bad credentials", { status: githubStatus });
  };
  let thrown = null;
  try {
    await worker.scheduled(controller, env, {});
  } catch (error) {
    thrown = error;
  } finally {
    globalThis.fetch = originalFetch;
  }
  return { slackPosts, thrown };
}

const failingScrape = async () => [
  { officeCode: "130000", status: "failed", error: "HTTP 503" },
];

test("a refused JEPX dispatch posts to Slack and still fails the invocation", async () => {
  const worker = createWorker({ scrape: async () => [] });
  const { slackPosts, thrown } = await run(
    worker,
    { cron: JEPX_CRON, scheduledTime: Date.UTC(2026, 11, 19, 4, 20) },
    { githubStatus: 401 },
  );

  assert.match(thrown.message, /HTTP 401/);
  assert.equal(slackPosts.length, 1);
  assert.match(slackPosts[0], /jepx-pipeline\.yml/);
  assert.match(slackPosts[0], /HTTP 401/);
  assert.doesNotMatch(slackPosts[0], /SECRET_VALUE/);
});

test("a failed JMA scrape posts only from the window's last slot", async () => {
  const worker = createWorker({ scrape: failingScrape });

  const early = await run(worker, { cron: JMA_CRON, scheduledTime: EARLY_SLOT });
  assert.match(early.thrown.message, /130000/);
  assert.equal(early.slackPosts.length, 0);

  const last = await run(worker, { cron: JMA_CRON, scheduledTime: LAST_SLOT });
  assert.match(last.thrown.message, /130000/);
  assert.equal(last.slackPosts.length, 1);
  assert.match(last.slackPosts[0], /130000 \(HTTP 503\)/);
});

test("a scrape that fails in an early slot and whose dispatch is refused posts the dispatch error", async () => {
  const worker = createWorker({ scrape: failingScrape });
  const { slackPosts, thrown } = await run(
    worker,
    { cron: JMA_CRON, scheduledTime: EARLY_SLOT },
    { githubStatus: 500 },
  );

  assert.match(thrown.message, /jma-forecast\.yml failed: HTTP 500/);
  assert.equal(slackPosts.length, 1);
});

test("a scrape that throws a non-Error still fails the invocation", async () => {
  const worker = createWorker({
    scrape: async () => {
      throw "boom";
    },
  });
  const { slackPosts, thrown } = await run(worker, { cron: JMA_CRON, scheduledTime: LAST_SLOT });

  assert.equal(thrown.message, "boom");
  assert.equal(slackPosts.length, 1);
});

test("a freshness check that throws posts to Slack and fails the invocation", async () => {
  const worker = createWorker({
    freshness: async () => {
      throw new Error("the RAW_BUCKET R2 binding is not configured");
    },
  });
  const { slackPosts, thrown } = await run(worker, {
    cron: FRESHNESS_CRON,
    scheduledTime: Date.UTC(2026, 11, 19, 9, 20),
  });

  assert.match(thrown.message, /RAW_BUCKET/);
  assert.equal(slackPosts.length, 1);
  assert.match(slackPosts[0], /RAW_BUCKET/);
});

test("the freshness cron dispatches nothing", async () => {
  let checked = 0;
  const worker = createWorker({
    freshness: async () => {
      checked += 1;
    },
  });
  const { slackPosts, thrown } = await run(
    worker,
    { cron: FRESHNESS_CRON, scheduledTime: Date.UTC(2026, 11, 19, 9, 20) },
    { githubStatus: 401 },
  );

  assert.equal(thrown, null);
  assert.equal(checked, 1);
  assert.equal(slackPosts.length, 0);
});

test("without SLACK_WEBHOOK_URL the error is not posted but the invocation still fails with it", async () => {
  const worker = createWorker({ scrape: async () => [] });
  const { SLACK_WEBHOOK_URL, ...envWithoutSlack } = ENV;
  const { slackPosts, thrown } = await run(
    worker,
    { cron: JEPX_CRON, scheduledTime: Date.UTC(2026, 11, 19, 4, 20) },
    { env: envWithoutSlack, githubStatus: 401 },
  );

  assert.match(thrown.message, /HTTP 401/);
  assert.equal(slackPosts.length, 0);
});

test("a Slack outage does not replace the original error", async () => {
  const worker = createWorker({ scrape: async () => [] });
  const { slackPosts, thrown } = await run(
    worker,
    { cron: JEPX_CRON, scheduledTime: Date.UTC(2026, 11, 19, 4, 20) },
    { githubStatus: 401, slackStatus: 403 },
  );

  assert.match(thrown.message, /workflow_dispatch of jepx-pipeline\.yml failed: HTTP 401/);
  assert.equal(slackPosts.length, 1);
});

test("the last JMA slot is minute 55", () => {
  assert.equal(isLastJmaSlot(LAST_SLOT), true);
  assert.equal(isLastJmaSlot(EARLY_SLOT), false);
  assert.equal(isLastJmaSlot(Date.UTC(2026, 11, 19, 2, 45)), false);
});

test("a failed Slack post names the status but not the webhook URL", async () => {
  const fetchImpl = async () => new Response("invalid_token", { status: 403 });
  await assert.rejects(
    postToSlack(ENV, "hello", fetchImpl),
    (error) => /HTTP 403 invalid_token/.test(error.message) && !error.message.includes("SECRET"),
  );
});

test("postToSlack sends the text as JSON and reports whether it sent", async () => {
  const calls = [];
  const fetchImpl = async (url, init) => {
    calls.push({ url, init });
    return new Response("ok", { status: 200 });
  };
  assert.equal(await postToSlack(ENV, "hello", fetchImpl), true);
  assert.equal(calls[0].url, SLACK_URL);
  assert.deepEqual(JSON.parse(calls[0].init.body), { text: "hello" });
  assert.equal(await postToSlack({}, "hello", fetchImpl), false);
  assert.equal(calls.length, 1);
});
