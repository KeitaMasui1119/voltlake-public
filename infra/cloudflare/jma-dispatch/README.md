# jma-dispatch — Cloudflare Cron Trigger for the JMA collection and the JEPX pipeline

A Worker whose only job is to start two workflows (via `workflow_dispatch`) on a
schedule: `.github/workflows/jma-forecast.yml` and
`.github/workflows/jepx-pipeline.yml`. Which cron starts which is
`WORKFLOW_BY_CRON` in `src/index.js`.

It was written for JMA and the JEPX pipeline was added later
(`docs/design/jepx-dispatch-worker.md`), so the Worker and this directory keep
the `jma` name: renaming a Worker creates a new one on Cloudflare, and the
token cannot be read back to move it.

## Why

The JMA forecast API returns only the newest issuance and keeps no archive, so
an issuance that is not collected is lost for good. GitHub's own `schedule`
drops most runs: even at 30 slots a day (#173, #174), the 11:00 issuance was
collected on none of three days (#178). A `workflow_dispatch` is not throttled
the way a `schedule` is, and a Cloudflare Cron Trigger runs on a reliable clock.

The same goes for the JEPX pipeline, which is not time-critical (JEPX
republishes the whole fiscal-year file) but is meant to refresh the silver and
gold tables twice a day. Its own `schedule` ran once a day and 22-160 minutes
late in November 2026.

For JMA the Worker also saves the forecast to R2 itself before it dispatches
(`src/scrape.js`, `docs/design/jma-worker-raw-scrape.md`): it fetches the ten
offices' JSON and writes the snapshot, `metadata.json` and the manifest through
the `RAW_BUCKET` R2 binding (the dev bucket, no credentials), with the same keys
as the Python scraper. It dispatches the workflow only when its own scrape did
not cover every office (an office failed, the scrape threw, or it reported no
office); otherwise the run would only find the manifest current and skip, at
about one billed Actions minute each, 18 a day (2026-12). A dead GitHub or
token therefore no longer loses an issuance, and the workflow's sparse
`schedule` stays as the backup for a dead Worker.
The raw ingestion log is one parquet with no locking, so the Worker never
writes it: `reconcile-jma-raw-log` (also run at the start of
`ingest-jma-forecast-raw-to-bronze`) adds the Worker's snapshots to it.
Which crons scrape is `SCRAPE_CRONS` in `src/index.js`.

JEPX has no pipeline logic in the Worker: its workflow still does the work,
with the `DEV_R2_*` secrets, exactly as before.

## What it does

`wrangler.jsonc` has two crons (UTC). Each calls
`POST /repos/<repo>/actions/workflows/<workflow>/dispatches` for its workflow:

| Cron | When | Workflow |
|---|---|---|
| `5,15,25,35,45,55 20,2,8 * * *` | every ten minutes for the hour after each JMA issuance (05:00 / 11:00 / 17:00 JST), 18 a day | `jma-forecast.yml` |
| `20 4,12 * * *` | 13:20 and 21:20 JST, one slot, no retries | `jepx-pipeline.yml` |

A JMA cron dispatches only when the Worker's scrape fell short (see above); in
normal operation it dispatches nothing. A second JEPX dispatch is not skipped: it runs the whole pipeline
again, which is why JEPX gets one slot. Each workflow's `concurrency` group
keeps its runs from overlapping (they would race on the shared ingestion log
and the catalog DB). A cron that is in `wrangler.jsonc` but not in
`WORKFLOW_BY_CRON` fails the invocation instead of starting a guessed workflow;
a test keeps the two in step.

Anything but `204` from GitHub throws, so the invocation shows as failed in
Cloudflare's logs. The error names the status and the start of GitHub's
answer, never the token.

## Setup (once)

You need a Cloudflare account (the free plan is enough) and write access to the repository.

1. **Create a GitHub token.** Settings → Developer settings → Personal access
   tokens → *Fine-grained tokens* → Generate:
   - Repository access: **Only select repositories** → `voltlake-public`
   - Permissions → Repository → **Actions: Read and write** (Metadata: Read-only is added automatically)
   - Expiration: 1 year. **Write the expiry date under "Token expiry" below.**
2. **Install and log in.**
   ```bash
   cd infra/cloudflare/jma-dispatch
   npm ci
   npx wrangler login
   ```
3. **Store the token as a Worker secret, then deploy.**
   ```bash
   npx wrangler secret put GITHUB_TOKEN   # paste the token when asked
   npx wrangler deploy
   ```
   The token is never in this repository: it is a secret, not a `vars` entry,
   and cannot be read back from Cloudflare.

## Smoke test (without waiting for the cron)

```bash
# .dev.vars is gitignored
printf 'GITHUB_TOKEN=<the token>\n' > .dev.vars
npx wrangler dev --test-scheduled
# in another terminal:
curl "http://localhost:8787/cdn-cgi/handler/scheduled"
gh run list --workflow jma-forecast.yml --event workflow_dispatch --limit 3
```

With every office saved or unchanged, no `workflow_dispatch` run appears: the
JMA cron dispatches only when the Worker's scrape fell short. One appears when
an office failed; outside an issuance window that run is harmless, because the
scrape finds unchanged bodies and skips them. Delete `.dev.vars` afterwards.

To fire the JEPX cron instead, pass it as `cron`. **This runs the whole JEPX
pipeline against dev**, so do not do it within 30 minutes of 13:20 / 21:20 JST
(the catalog DB would collide):

```bash
curl "http://localhost:8787/cdn-cgi/handler/scheduled?cron=20+4,12+*+*+*"
gh run list --workflow jepx-pipeline.yml --event workflow_dispatch --limit 3
```

## Checking it is working

- After a JMA window, `uv run python src/main.py reconcile-jma-raw-log` should
  report the snapshots the Worker saved (the Actions run skips as unchanged).
  The R2 keys under `raw/jma/forecast/office=<code>/ingested_at=<UTC>/` are
  the Worker's when no Actions run saved that issuance.
- `npx wrangler tail` while a window is open (next windows after a deploy:
  05:05, 11:05, 17:05 JST) shows each invocation.
- `gh run list --workflow jma-forecast.yml --event workflow_dispatch` shows a run
  only for a slot whose Worker scrape fell short; in normal operation it shows
  none. `npx wrangler tail` or the Worker's logs show each slot instead.
- For JEPX, `gh run list --workflow jepx-pipeline.yml --event workflow_dispatch`
  should show a run a few minutes after 13:20 and 21:20 JST, and
  `check-jepx-gold` in it should succeed.
- The real test for JMA is the data: all three issuances (05:00, 11:00, 17:00) appear
  in raw for several days in a row. Silver keeps every issuance, so
  `silver.jma_forecast_daily` grouped by `report_datetime` shows it.

## Token expiry

| Token | Expires | Where it lives |
|---|---|---|
| GitHub fine-grained token (`GITHUB_TOKEN`) | _fill in after step 1_ | Worker secret only |

GitHub emails before a fine-grained token expires. To rotate: create a new
token and run `npx wrangler secret put GITHUB_TOKEN` again; no redeploy is needed.
If the token dies, every invocation fails with HTTP 401 in the Worker's logs and
the GitHub `schedule` backup in `jma-forecast.yml` keeps collecting meanwhile,
which is why that backup is kept.

## Tests

```bash
npm test                 # or: uv run nox -s worker (also run by CI)
```

No dependencies are needed to run them: `node --test` and a fake `fetch`.
