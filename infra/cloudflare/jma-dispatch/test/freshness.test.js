import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import {
  POWER_USAGE_AREAS,
  addDays,
  checkFreshness,
  fiscalYear,
  formatFreshnessReport,
  freshnessChecks,
  jstDate,
  runFreshnessCheck,
} from "../src/freshness.js";
import { OFFICE_CODES } from "../src/scrape.js";

const HOUR = 60 * 60 * 1000;
// 2026-12-19 18:20 JST, when the cron fires.
const NOW = Date.UTC(2026, 11, 19, 9, 20);
const hoursAgo = (hours) => new Date(NOW - hours * HOUR);

/** An R2 bucket stand-in holding `objects` (key -> uploaded Date). */
function fakeBucket(objects, { failHead = () => false } = {}) {
  return {
    async head(key) {
      if (failHead(key)) throw new Error(`R2 head failed for ${key}`);
      return key in objects ? { key, uploaded: objects[key] } : null;
    },
    async list({ prefix, limit }) {
      const keys = Object.keys(objects)
        .filter((key) => key.startsWith(prefix))
        .sort()
        .slice(0, limit);
      return { objects: keys.map((key) => ({ key, uploaded: objects[key] })) };
    },
  };
}

/** Every dataset as it looks on a normal day at 18:20 JST. */
function healthyObjects() {
  const objects = {
    "raw/jepx/spot_price/manifests/year=2026/latest.json": hoursAgo(5),
    "raw/hjks/manifests/outages/latest.json": hoursAgo(19),
    "raw/occto/area_demand_actuals/target_range=2026-12-12_2026-12-18/ingested_at=20261218T210000Z/a.csv":
      hoursAgo(12),
    "raw/occto/unit_generation/manifests/target_date=2026-12-18/latest.json":
      hoursAgo(3),
  };
  for (const office of OFFICE_CODES) {
    objects[`raw/jma/forecast/manifests/office=${office}/latest.json`] = hoursAgo(1);
  }
  for (const area of POWER_USAGE_AREAS) {
    objects[`raw/power_usage/${area}/manifests/target_date=2026-12-18/latest.json`] =
      hoursAgo(7);
  }
  return objects;
}

const lateNames = (results) => results.filter((r) => !r.ok).map((r) => r.name);

test("date helpers work in JST", () => {
  assert.equal(jstDate(Date.UTC(2026, 11, 18, 15, 0)), "2026-12-19");
  assert.equal(jstDate(Date.UTC(2026, 11, 18, 14, 59)), "2026-12-18");
  assert.equal(addDays("2026-03-01", -1), "2026-02-28");
  assert.equal(addDays("2026-12-31", 1), "2027-01-01");
  assert.equal(fiscalYear("2027-03-31"), 2026);
  assert.equal(fiscalYear("2027-04-01"), 2027);
});

test("a normal day has nothing late and posts nothing", async () => {
  const env = { RAW_BUCKET: fakeBucket(healthyObjects()), SLACK_WEBHOOK_URL: "https://hooks.slack.com/x" };
  let posts = 0;
  const results = await runFreshnessCheck(env, {
    now: () => NOW,
    fetchImpl: async () => {
      posts += 1;
      return new Response("ok");
    },
  });

  assert.deepEqual(lateNames(results), []);
  assert.equal(results.length, freshnessChecks().length);
  assert.equal(posts, 0);
});

test("a daily dataset one day behind is still fine; two days behind is late", async () => {
  const objects = healthyObjects();
  delete objects["raw/power_usage/chubu/manifests/target_date=2026-12-18/latest.json"];
  objects["raw/power_usage/chubu/manifests/target_date=2026-12-17/latest.json"] = hoursAgo(30);
  delete objects["raw/power_usage/kansai/manifests/target_date=2026-12-18/latest.json"];
  objects["raw/power_usage/kansai/manifests/target_date=2026-12-16/latest.json"] = hoursAgo(50);

  const results = await checkFreshness({ RAW_BUCKET: fakeBucket(objects) }, { now: () => NOW });

  assert.deepEqual(lateNames(results), ["電力使用状況 kansai"]);
  const kansai = results.find((r) => r.name === "電力使用状況 kansai");
  assert.match(kansai.detail, /2026-12-17 以降/);
});

test("OCCTO area demand passes on yesterday's range and fails without it", async () => {
  const objects = healthyObjects();
  const today = await checkFreshness({ RAW_BUCKET: fakeBucket(objects) }, { now: () => NOW });
  assert.ok(today.find((r) => r.name.startsWith("OCCTO エリア")).ok);

  for (const key of Object.keys(objects)) {
    if (key.startsWith("raw/occto/area_demand_actuals/")) delete objects[key];
  }
  objects["raw/occto/area_demand_actuals/target_range=2026-12-11_2026-12-17/ingested_at=x/a.csv"] =
    hoursAgo(36);
  const dayLate = await checkFreshness({ RAW_BUCKET: fakeBucket(objects) }, { now: () => NOW });
  assert.ok(dayLate.find((r) => r.name.startsWith("OCCTO エリア")).ok);

  delete objects["raw/occto/area_demand_actuals/target_range=2026-12-11_2026-12-17/ingested_at=x/a.csv"];
  const gone = await checkFreshness({ RAW_BUCKET: fakeBucket(objects) }, { now: () => NOW });
  assert.deepEqual(lateNames(gone), ["OCCTO エリア需要実績 (需給パイプライン)"]);
});

test("maxAge datasets fail past their limit or when missing", async () => {
  const objects = healthyObjects();
  objects["raw/jepx/spot_price/manifests/year=2026/latest.json"] = hoursAgo(31);
  objects["raw/jma/forecast/manifests/office=130000/latest.json"] = hoursAgo(13);
  delete objects["raw/hjks/manifests/outages/latest.json"];

  const results = await checkFreshness({ RAW_BUCKET: fakeBucket(objects) }, { now: () => NOW });

  assert.deepEqual(lateNames(results).sort(), [
    "HJKS 停止情報",
    "JEPX スポット価格",
    "JMA 予報 JSON 130000",
  ]);
  const jepx = results.find((r) => r.name === "JEPX スポット価格");
  assert.match(jepx.detail, /最終更新 12\/18 11:20 JST \(31時間前、期限 30時間\)/);
});

test("JEPX takes the newer of this and last fiscal year's file", async () => {
  const objects = healthyObjects();
  delete objects["raw/jepx/spot_price/manifests/year=2026/latest.json"];
  // 2027-04-01: the new fiscal year's file may not exist yet.
  const april = Date.UTC(2027, 3, 1, 9, 20);
  objects["raw/jepx/spot_price/manifests/year=2026/latest.json"] = new Date(april - 4 * HOUR);
  const results = await checkFreshness({ RAW_BUCKET: fakeBucket(objects) }, { now: () => april });
  assert.ok(results.find((r) => r.name === "JEPX スポット価格").ok);
});

test("an R2 error fails only that check", async () => {
  const bucket = fakeBucket(healthyObjects(), {
    failHead: (key) => key.includes("office=016000"),
  });
  const results = await checkFreshness({ RAW_BUCKET: bucket }, { now: () => NOW });

  assert.deepEqual(lateNames(results), ["JMA 予報 JSON 016000"]);
  assert.match(results.find((r) => !r.ok).detail, /確認できませんでした/);
});

test("the report lists only the late datasets and escapes them", () => {
  const text = formatFreshnessReport([
    { name: "A", ok: true, detail: "最終更新 12/19 13:00 JST" },
    { name: "B<x>", ok: false, detail: "データが見つかりません" },
  ]);
  assert.match(text, /2件中 1件が期限切れ/);
  assert.match(text, /• B&lt;x&gt;: データが見つかりません/);
  assert.doesNotMatch(text, /• A/);
});

test("nothing late posts nothing, unless FRESHNESS_REPORT_ALL asks for a summary", async () => {
  const ok = [{ name: "A", ok: true, detail: "最終更新 12/19 13:00 JST (5時間前、期限 30時間)" }];
  assert.equal(formatFreshnessReport(ok), null);
  assert.match(formatFreshnessReport(ok, { reportAll: true }), /すべて期限内/);

  const posts = [];
  const env = {
    RAW_BUCKET: fakeBucket(healthyObjects()),
    SLACK_WEBHOOK_URL: "https://hooks.slack.com/x",
    FRESHNESS_REPORT_ALL: "true",
  };
  await runFreshnessCheck(env, {
    now: () => NOW,
    fetchImpl: async (url, init) => {
      posts.push(JSON.parse(init.body).text);
      return new Response("ok");
    },
  });
  assert.equal(posts.length, 1);
  assert.match(posts[0], /すべて期限内/);
});

test("without the R2 binding the check throws", async () => {
  await assert.rejects(checkFreshness({}, { now: () => NOW }), /RAW_BUCKET/);
});

test("the backup of the retired SQLite catalog is not watched", () => {
  // Nothing has written it since the Basin cutover, so watching its age would
  // post a false alert every day.
  const keys = freshnessChecks().flatMap((check) =>
    check.keys ? check.keys("2026-12-19") : [],
  );
  assert.deepEqual(keys.filter((key) => key.startsWith("metadata/catalog_backup/")), []);
});

test("a late dataset is posted even without a webhook URL set, it is only logged", async () => {
  const objects = healthyObjects();
  delete objects["raw/hjks/manifests/outages/latest.json"];
  const results = await runFreshnessCheck({ RAW_BUCKET: fakeBucket(objects) }, { now: () => NOW });
  assert.deepEqual(lateNames(results), ["HJKS 停止情報"]);
});

test("the power usage areas are the workflow's default areas", () => {
  const workflow = readFileSync(
    new URL("../../../../.github/workflows/power-usage-pipeline.yml", import.meta.url),
    "utf8",
  );
  const match = workflow.match(/AREAS_INPUT:-([a-z ]+)\}/);
  assert.ok(match, "default areas not found in power-usage-pipeline.yml");
  assert.deepEqual([...POWER_USAGE_AREAS].sort(), match[1].trim().split(/\s+/).sort());
});
