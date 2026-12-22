// A daily check that each dataset's newest raw data in R2 is recent enough, so
// a pipeline whose GitHub `schedule` never started is noticed (a run that never
// starts sends no failure notice). It reads object keys and upload times only,
// through the RAW_BUCKET binding, and posts the late ones to Slack.
// The limits per dataset and why: README.md ("Slack alerts").

import { OFFICE_CODES } from "./scrape.js";
import { escapeSlack, postToSlack } from "./slack.js";

const HOUR_MS = 60 * 60 * 1000;
const DAY_MS = 24 * HOUR_MS;
const JST_OFFSET_MS = 9 * HOUR_MS;

/** 18:20 JST. The deadlines below assume the check runs at this time. */
export const FRESHNESS_CRON = "20 9 * * *";

/**
 * The areas power-usage-pipeline.yml runs when no area is given (Hokkaido and
 * Tokyo joined on 2026-12-19, #12). A test keeps the two lists in step.
 */
export const POWER_USAGE_AREAS = [
  "hokkaido",
  "tokyo",
  "hokuriku",
  "chubu",
  "chugoku",
  "kansai",
];

/** The catalog every scheduled pipeline restores and backs up. */
export const CATALOG_LATEST_KEY = "metadata/catalog_backup/dlh_dev/latest.db";

/** The JST calendar date of `ms` as YYYY-MM-DD. */
export function jstDate(ms) {
  return new Date(ms + JST_OFFSET_MS).toISOString().slice(0, 10);
}

/** YYYY-MM-DD `days` after `isoDate` (negative for before). */
export function addDays(isoDate, days) {
  return new Date(Date.parse(`${isoDate}T00:00:00Z`) + days * DAY_MS)
    .toISOString()
    .slice(0, 10);
}

/** JEPX's fiscal year (April start) of a JST date. */
export function fiscalYear(isoDate) {
  const [year, month] = isoDate.split("-").map(Number);
  return month >= 4 ? year : year - 1;
}

function jstStamp(ms) {
  return new Date(ms + JST_OFFSET_MS)
    .toISOString()
    .slice(5, 16)
    .replace("-", "/")
    .replace("T", " ");
}

/**
 * Every check. Three kinds of rule:
 *
 * - `latestDate`: a key exists per data date (the daily datasets keep a
 *   manifest per target date, written the first time the date is fetched). The
 *   check passes when any of `keys(today)` exists. Those keys are the newest
 *   dates a run in the last day and a half would have written, so it fails
 *   only after about two days without a successful fetch: GitHub's `schedule`
 *   starts these hours late or drops a day, and each run re-fetches D-7..D-1.
 * - `latestPrefix`: the same, for a dataset whose run writes under a prefix
 *   named after its date range (OCCTO area demand, the last step of
 *   supply-demand-pipeline.yml).
 * - `maxAge`: one object is rewritten whenever the data changes; the check
 *   passes when the newest of `keys(today)` was uploaded within `maxAgeHours`.
 *
 * `today` is the JST date the check runs on.
 */
export function freshnessChecks() {
  const dailyManifests = (prefix) => (today) =>
    [1, 2].map(
      (back) =>
        `${prefix}/manifests/target_date=${addDays(today, -back)}/latest.json`,
    );
  return [
    {
      name: "JEPX スポット価格",
      rule: "maxAge",
      // Worker dispatch at 13:20 and 21:20 JST; the file grows every day.
      // At 18:20 the newest should be today's 13:20 run, so 30 h means both
      // today's run and yesterday's two failed to fetch.
      maxAgeHours: 30,
      keys: (today) => {
        const year = fiscalYear(today);
        // Around April 1 the newest file may be either fiscal year's.
        return [year, year - 1].map(
          (y) => `raw/jepx/spot_price/manifests/year=${y}/latest.json`,
        );
      },
    },
    ...OFFICE_CODES.map((office) => ({
      name: `JMA 予報 JSON ${office}`,
      rule: "maxAge",
      // Saved by this Worker after the 05:00 / 11:00 / 17:00 JST issuances.
      // At 18:20, 8 h passes when the 11:00 or the 17:00 one was saved. A
      // single missed slot is reported by the scrape itself (index.js).
      maxAgeHours: 8,
      keys: () => [`raw/jma/forecast/manifests/office=${office}/latest.json`],
    })),
    ...POWER_USAGE_AREAS.map((area) => ({
      name: `電力使用状況 ${area}`,
      rule: "latestDate",
      keys: dailyManifests(`raw/power_usage/${area}`),
    })),
    {
      name: "OCCTO ユニット別発電実績",
      rule: "latestDate",
      keys: dailyManifests("raw/occto/unit_generation"),
    },
    {
      name: "OCCTO エリア需要実績 (需給パイプライン)",
      rule: "latestPrefix",
      // A run on day X saves under target_range=(X-7)_(X-1)/.
      prefixes: (today) =>
        [1, 2].map((back) => {
          const to = addDays(today, -back);
          return `raw/occto/area_demand_actuals/target_range=${addDays(to, -6)}_${to}/`;
        }),
    },
    {
      name: "HJKS 停止情報",
      rule: "maxAge",
      // The whole outage history, saved only when it changed. Changes almost
      // every day, but not certainly, and the 23:40 JST run starts hours late.
      maxAgeHours: 72,
      keys: () => ["raw/hjks/manifests/outages/latest.json"],
    },
    {
      name: "カタログ (latest.db)",
      rule: "maxAge",
      // Every bronze/silver/gold run backs it up, JEPX at least once a day.
      // Stale means no transform has succeeded for more than a day, the JMA
      // bronze/silver pipeline included, which has no raw data of its own.
      maxAgeHours: 30,
      keys: () => [CATALOG_LATEST_KEY],
    },
  ];
}

async function newestUpload(bucket, keys) {
  let newest = null;
  for (const key of keys) {
    const object = await bucket.head(key);
    if (object && (newest === null || object.uploaded > newest)) {
      newest = object.uploaded;
    }
  }
  return newest;
}

async function evaluate(check, bucket, nowMs) {
  const today = jstDate(nowMs);
  if (check.rule === "maxAge") {
    const uploaded = await newestUpload(bucket, check.keys(today));
    if (uploaded === null) return { ok: false, detail: "データが見つかりません" };
    const ageHours = (nowMs - uploaded.getTime()) / HOUR_MS;
    const detail = `最終更新 ${jstStamp(uploaded.getTime())} JST (${Math.floor(ageHours)}時間前、期限 ${check.maxAgeHours}時間)`;
    return { ok: ageHours <= check.maxAgeHours, detail };
  }
  if (check.rule === "latestDate") {
    const keys = check.keys(today);
    for (const key of keys) {
      if (await bucket.head(key)) return { ok: true, detail: key };
    }
    return {
      ok: false,
      detail: `${addDays(today, -2)} 以降の日付の分がありません`,
    };
  }
  if (check.rule === "latestPrefix") {
    for (const prefix of check.prefixes(today)) {
      const listed = await bucket.list({ prefix, limit: 1 });
      if (listed.objects.length > 0) return { ok: true, detail: prefix };
    }
    return {
      ok: false,
      detail: `${addDays(today, -2)} までの分を取った実行がありません`,
    };
  }
  throw new Error(`unknown freshness rule "${check.rule}"`);
}

/**
 * Run every check; never throws for one check (an R2 error is reported as
 * that check failing), so one bad key cannot hide the others.
 */
export async function checkFreshness(env, { now = () => Date.now() } = {}) {
  if (!env.RAW_BUCKET) {
    throw new Error("the RAW_BUCKET R2 binding is not configured");
  }
  const nowMs = now();
  const results = [];
  for (const check of freshnessChecks()) {
    try {
      results.push({ name: check.name, ...(await evaluate(check, env.RAW_BUCKET, nowMs)) });
    } catch (error) {
      results.push({
        name: check.name,
        ok: false,
        detail: `確認できませんでした: ${String(error?.message ?? error)}`,
      });
    }
  }
  return results;
}

/** The Slack text for `results`, or null when there is nothing to post. */
export function formatFreshnessReport(results, { reportAll = false } = {}) {
  const late = results.filter((result) => !result.ok);
  const line = (result) => `• ${escapeSlack(result.name)}: ${escapeSlack(result.detail)}`;
  if (late.length > 0) {
    return [
      `:hourglass: *VoltLake データ鮮度*: ${results.length}件中 ${late.length}件が期限切れです`,
      ...late.map(line),
    ].join("\n");
  }
  if (!reportAll) return null;
  return [
    `:white_check_mark: *VoltLake データ鮮度*: ${results.length}件すべて期限内です`,
    ...results.filter((result) => result.detail.startsWith("最終更新")).map(line),
  ].join("\n");
}

/**
 * The scheduled job: check, then post the late datasets. With the var
 * FRESHNESS_REPORT_ALL set to "true" it posts a summary even when nothing is
 * late (for a test run).
 */
export async function runFreshnessCheck(env, { now, fetchImpl } = {}) {
  const results = await checkFreshness(env, { now });
  const text = formatFreshnessReport(results, {
    reportAll: env.FRESHNESS_REPORT_ALL === "true",
  });
  for (const result of results) {
    (result.ok ? console.log : console.warn)(
      `freshness ${result.ok ? "ok" : "LATE"}: ${result.name}: ${result.detail}`,
    );
  }
  if (text !== null) await postToSlack(env, text, fetchImpl);
  return results;
}
