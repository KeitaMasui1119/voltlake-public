// Fetches the JMA forecast JSON of every power-area office and writes the raw
// snapshots straight to R2, with the same keys and shape as the Python scraper
// (src/pipeline/jma/source_to_raw_jma_forecast.py), so one bronze loader reads
// whichever of the two wrote them. Design: docs/design/jma-worker-raw-scrape.md.
//
// This writes snapshots and manifests only. The raw ingestion log is one
// parquet with no locking, so it is left to Python (`reconcile-jma-raw-log`).

export const OBJECT_PREFIX = "raw/jma/forecast";
export const FORECAST_URL_TEMPLATE =
  "https://www.jma.go.jp/bosai/forecast/data/forecast/{office_code}.json";

// One office per power area. Must equal JMA_OFFICES in the Python scraper; a
// test compares the two files.
export const OFFICE_CODES = [
  "016000", // hokkaido
  "040000", // tohoku
  "130000", // tokyo
  "170000", // hokuriku
  "230000", // chubu
  "270000", // kansai
  "340000", // chugoku
  "370000", // shikoku
  "400000", // kyushu
  "471000", // okinawa
];

// Python's OFFICE_INTERVAL_SECONDS: do not hit the API ten times at once.
export const OFFICE_INTERVAL_MS = 1000;
const HTML_SNIFF_BYTES = 512;

/** `20261128T080500`, the UTC stamp the Python scraper puts in the prefix. */
function snapshotStamp(date) {
  return date.toISOString().replace(/[-:]/g, "").replace(/\.\d{3}Z$/, "");
}

/** `2026-11-28T08:05:00+00:00`, what Python's isoformat() writes. */
function isoUtc(date) {
  return date.toISOString().replace(/\.\d{3}Z$/, "+00:00");
}

async function sha256Hex(bytes) {
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  return [...new Uint8Array(digest)]
    .map((byte) => byte.toString(16).padStart(2, "0"))
    .join("");
}

/**
 * The hash the last save recorded, or null when there is no usable manifest.
 * An unreadable manifest counts as absent: skipping on it would drop a forecast
 * that cannot be fetched again, while saving anew costs one duplicate.
 */
async function previousSha256(bucket, manifestKey) {
  const object = await bucket.get(manifestKey);
  if (object === null) return null;
  try {
    const manifest = JSON.parse(await object.text());
    return typeof manifest?.sha256 === "string" ? manifest.sha256 : null;
  } catch {
    return null;
  }
}

/** Throws unless `bytes` is a JSON document (a maintenance page is HTML). */
function assertJson(bytes, url) {
  const head = new TextDecoder()
    .decode(bytes.slice(0, HTML_SNIFF_BYTES))
    .trimStart();
  if (head.startsWith("<")) {
    throw new Error(`${url} returned an HTML page`);
  }
  try {
    JSON.parse(new TextDecoder().decode(bytes));
  } catch {
    throw new Error(`${url} did not return valid JSON`);
  }
}

// Snapshot keys carry the time to the second, and the Python scraper writes the
// same keys. Two saves of different revisions in one second would overwrite each
// other, and the API keeps no archive, so the earlier one would be lost for good.
const MAX_KEY_ATTEMPTS = 5;

/**
 * Write forecast.json under a key nothing else has taken, moving to the next
 * second when the key exists. R2 refuses the write (put returns null) when the
 * precondition fails, so this cannot overwrite a snapshot.
 */
async function putNewSnapshot({ bucket, officeCode, body, now, options }) {
  for (let attempt = 0; attempt < MAX_KEY_ATTEMPTS; attempt += 1) {
    const ingestedAt = new Date(now.getTime() + attempt * 1000);
    const prefix = `${OBJECT_PREFIX}/office=${officeCode}/ingested_at=${snapshotStamp(ingestedAt)}`;
    const written = await bucket.put(`${prefix}/forecast.json`, body, {
      ...options,
      onlyIf: { etagDoesNotMatch: "*" },
    });
    if (written !== null) return { ingestedAt, prefix };
  }
  throw new Error(
    `no free snapshot key for office ${officeCode} after ${MAX_KEY_ATTEMPTS} attempts`,
  );
}

/**
 * Save one office's forecast unless it is unchanged since the last save.
 *
 * Write order matches Python: snapshot, metadata, then the manifest last, so
 * the manifest means "the snapshot is written". A crash in between leaves the
 * manifest on the previous hash and the next run saves the forecast again.
 */
async function snapshotOffice({ officeCode, bucket, fetchImpl, now }) {
  const url = FORECAST_URL_TEMPLATE.replace("{office_code}", officeCode);
  const response = await fetchImpl(url);
  if (response.status !== 200) {
    throw new Error(`${url} answered HTTP ${response.status}`);
  }
  const body = new Uint8Array(await response.arrayBuffer());
  assertJson(body, url);
  const sha256 = await sha256Hex(body);

  const manifestKey = `${OBJECT_PREFIX}/manifests/office=${officeCode}/latest.json`;
  if ((await previousSha256(bucket, manifestKey)) === sha256) {
    return { officeCode, status: "skipped", sha256 };
  }

  const jsonType = { httpMetadata: { contentType: "application/json" } };
  const { ingestedAt, prefix } = await putNewSnapshot({
    bucket,
    officeCode,
    body,
    now: now(),
    options: jsonType,
  });

  const metadata = JSON.stringify(
    {
      source_url: url,
      ingested_at: isoUtc(ingestedAt),
      office_code: officeCode,
      sha256,
      content_length: body.byteLength,
      etag: response.headers.get("ETag"),
      last_modified: response.headers.get("Last-Modified"),
    },
    null,
    2,
  );
  await bucket.put(`${prefix}/metadata.json`, metadata, jsonType);
  await bucket.put(manifestKey, metadata, jsonType);
  return { officeCode, status: "saved", sha256, prefix };
}

/**
 * Fetch every office and save each forecast that changed.
 *
 * One office failing does not stop the others (their forecasts are as
 * perishable). Failures come back in the result; the caller decides what they
 * mean, so that it can still do its own work (the workflow dispatch) first.
 *
 * @param {{RAW_BUCKET: R2Bucket}} env
 * @returns {Promise<Array<{officeCode: string, status: string, error?: string}>>}
 */
export async function scrapeJmaForecast(
  env,
  {
    fetchImpl = fetch,
    now = () => new Date(),
    sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
  } = {},
) {
  if (!env.RAW_BUCKET) {
    throw new Error("the RAW_BUCKET R2 binding is not configured");
  }
  const results = [];
  for (const [index, officeCode] of OFFICE_CODES.entries()) {
    if (index > 0) await sleep(OFFICE_INTERVAL_MS);
    try {
      results.push(
        await snapshotOffice({
          officeCode,
          bucket: env.RAW_BUCKET,
          fetchImpl,
          now,
        }),
      );
    } catch (error) {
      results.push({
        officeCode,
        status: "failed",
        error: String(error?.message ?? error),
      });
    }
  }
  return results;
}
