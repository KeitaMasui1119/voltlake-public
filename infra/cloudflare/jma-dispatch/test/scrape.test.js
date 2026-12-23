import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import {
  OFFICE_CODES,
  OFFICE_INTERVAL_MS,
  scrapeJmaForecast,
} from "../src/scrape.js";

const NOW = new Date("2026-11-28T08:05:09.123Z");
const BODY = JSON.stringify([{ reportDatetime: "2026-11-28T05:00:00+09:00" }]);

/** An in-memory R2 bucket that records the order of its writes. */
function fakeBucket(initial = {}) {
  const store = new Map(Object.entries(initial));
  const puts = [];
  return {
    store,
    puts,
    async get(key) {
      if (!store.has(key)) return null;
      const value = store.get(key);
      return { text: async () => value };
    },
    async put(key, value, options = {}) {
      // R2's conditional write: etagDoesNotMatch "*" means "only if absent".
      if (options.onlyIf?.etagDoesNotMatch === "*" && store.has(key)) return null;
      puts.push(key);
      store.set(
        key,
        typeof value === "string" ? value : new TextDecoder().decode(value),
      );
      return { key };
    },
  };
}

/** A fetch that answers `body` for every office unless `overrides` has the code. */
function fakeFetch(body = BODY, overrides = {}) {
  const urls = [];
  const fetchImpl = async (url) => {
    urls.push(url);
    const code = url.match(/forecast\/(\d+)\.json/)[1];
    const answer = overrides[code] ?? { status: 200, body };
    return new Response(answer.body, {
      status: answer.status,
      headers: { ETag: '"abc"', "Last-Modified": "Sat, 28 Nov 2026 08:00:00 GMT" },
    });
  };
  return { urls, fetchImpl };
}

const sleeps = [];
const options = (fetchImpl) => ({
  fetchImpl,
  now: () => NOW,
  sleep: async (ms) => {
    sleeps.push(ms);
  },
});

test("saves a snapshot, its metadata and the manifest, in that order", async () => {
  const bucket = fakeBucket();
  const { fetchImpl } = fakeFetch();

  await scrapeJmaForecast({ RAW_BUCKET: bucket }, options(fetchImpl));

  const tokyo = bucket.puts.filter((key) => key.includes("130000"));
  assert.deepEqual(tokyo, [
    "raw/jma/forecast/office=130000/ingested_at=20261128T080509/forecast.json",
    "raw/jma/forecast/office=130000/ingested_at=20261128T080509/metadata.json",
    "raw/jma/forecast/manifests/office=130000/latest.json",
  ]);
  assert.equal(
    bucket.store.get(
      "raw/jma/forecast/office=130000/ingested_at=20261128T080509/forecast.json",
    ),
    BODY,
  );
});

test("writes the metadata fields the Python scraper writes", async () => {
  const bucket = fakeBucket();
  const { fetchImpl } = fakeFetch();

  await scrapeJmaForecast({ RAW_BUCKET: bucket }, options(fetchImpl));

  const manifest = JSON.parse(
    bucket.store.get("raw/jma/forecast/manifests/office=130000/latest.json"),
  );
  assert.deepEqual(Object.keys(manifest), [
    "source_url",
    "ingested_at",
    "office_code",
    "sha256",
    "content_length",
    "etag",
    "last_modified",
  ]);
  assert.equal(
    manifest.source_url,
    "https://www.jma.go.jp/bosai/forecast/data/forecast/130000.json",
  );
  assert.equal(manifest.ingested_at, "2026-11-28T08:05:09+00:00");
  assert.equal(manifest.content_length, new TextEncoder().encode(BODY).length);
  assert.match(manifest.sha256, /^[0-9a-f]{64}$/);
  assert.equal(manifest.etag, '"abc"');
});

test("skips an office whose body matches the manifest's hash", async () => {
  const bucket = fakeBucket();
  const { fetchImpl } = fakeFetch();
  await scrapeJmaForecast({ RAW_BUCKET: bucket }, options(fetchImpl));
  const writesAfterFirstRun = bucket.puts.length;

  const results = await scrapeJmaForecast(
    { RAW_BUCKET: bucket },
    options(fetchImpl),
  );

  assert.equal(bucket.puts.length, writesAfterFirstRun);
  assert.ok(results.every((result) => result.status === "skipped"));
});

test("saves again when the manifest is unreadable", async () => {
  const bucket = fakeBucket({
    "raw/jma/forecast/manifests/office=130000/latest.json": "{not json",
  });
  const { fetchImpl } = fakeFetch();

  const results = await scrapeJmaForecast(
    { RAW_BUCKET: bucket },
    options(fetchImpl),
  );

  assert.equal(results.find((r) => r.officeCode === "130000").status, "saved");
});

test("refuses an HTML page and a non-JSON body, and saves nothing for them", async () => {
  const bucket = fakeBucket();
  const { fetchImpl } = fakeFetch(BODY, {
    130000: { status: 200, body: "<html>maintenance</html>" },
    270000: { status: 200, body: "not json at all" },
  });

  const results = await scrapeJmaForecast(
    { RAW_BUCKET: bucket },
    options(fetchImpl),
  );

  const byCode = Object.fromEntries(results.map((r) => [r.officeCode, r]));
  assert.equal(byCode["130000"].status, "failed");
  assert.match(byCode["130000"].error, /HTML/);
  assert.equal(byCode["270000"].status, "failed");
  assert.match(byCode["270000"].error, /valid JSON/);
  assert.equal(bucket.puts.filter((k) => k.includes("130000")).length, 0);
  assert.equal(bucket.puts.filter((k) => k.includes("270000")).length, 0);
});

test("one failing office does not stop the others", async () => {
  const bucket = fakeBucket();
  const { fetchImpl } = fakeFetch(BODY, { 130000: { status: 503, body: "" } });

  const results = await scrapeJmaForecast(
    { RAW_BUCKET: bucket },
    options(fetchImpl),
  );

  assert.equal(results.length, OFFICE_CODES.length);
  assert.equal(results.filter((r) => r.status === "failed").length, 1);
  assert.equal(results.filter((r) => r.status === "saved").length, 9);
  assert.match(results.find((r) => r.status === "failed").error, /503/);
});

test("pauses between offices, not before the first", async () => {
  sleeps.length = 0;
  const { fetchImpl } = fakeFetch();

  await scrapeJmaForecast({ RAW_BUCKET: fakeBucket() }, options(fetchImpl));

  assert.equal(sleeps.length, OFFICE_CODES.length - 1);
  assert.ok(sleeps.every((ms) => ms === OFFICE_INTERVAL_MS));
});

test("throws a clear error when the R2 binding is missing", async () => {
  await assert.rejects(
    scrapeJmaForecast({}, options(fakeFetch().fetchImpl)),
    /RAW_BUCKET/,
  );
});

test("the office list is the Python scraper's JMA_OFFICES", () => {
  const source = readFileSync(
    new URL(
      "../../../../src/pipeline/jma/source_to_raw_jma_forecast.py",
      import.meta.url,
    ),
    "utf8",
  );
  const pythonCodes = [...source.matchAll(/JMAOffice\(\s*"[a-z]+",\s*"(\d{6})"/g)]
    .map((match) => match[1]);

  assert.deepEqual(OFFICE_CODES, pythonCodes);
});

test("never overwrites a snapshot another writer saved in the same second", async () => {
  const taken =
    "raw/jma/forecast/office=130000/ingested_at=20261128T080509/forecast.json";
  const bucket = fakeBucket({ [taken]: "the other writer's revision" });
  const { fetchImpl } = fakeFetch();

  await scrapeJmaForecast({ RAW_BUCKET: bucket }, options(fetchImpl));

  assert.equal(bucket.store.get(taken), "the other writer's revision");
  const next =
    "raw/jma/forecast/office=130000/ingested_at=20261128T080510/forecast.json";
  assert.equal(bucket.store.get(next), BODY);
  assert.ok(
    bucket.store.has(next.replace("forecast.json", "metadata.json")),
    "metadata sits beside the key that was actually written",
  );
});

test("fails the office when no free key is found, saving no metadata", async () => {
  const taken = Object.fromEntries(
    [9, 10, 11, 12, 13].map((second) => [
      `raw/jma/forecast/office=130000/ingested_at=20261128T0805${String(second).padStart(2, "0")}/forecast.json`,
      "taken",
    ]),
  );
  const bucket = fakeBucket(taken);
  const { fetchImpl } = fakeFetch();

  const results = await scrapeJmaForecast(
    { RAW_BUCKET: bucket },
    options(fetchImpl),
  );

  const tokyo = results.find((r) => r.officeCode === "130000");
  assert.equal(tokyo.status, "failed");
  assert.match(tokyo.error, /no free snapshot key/);
  assert.ok(!bucket.store.has("raw/jma/forecast/manifests/office=130000/latest.json"));
});
