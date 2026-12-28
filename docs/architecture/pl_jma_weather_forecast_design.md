# JMA Weather Forecast Pipeline — High-Level Design

`src/orchestration/pl_jma_weather_forecast.py` — the ADF-like orchestrator for
the JMA (気象庁) forecast. One entry point:

| CLI command | Function | Purpose |
|---|---|---|
| `run-jma-orchestrator` | `run_jma_orchestrated_pipeline()` | One forward-moving run: fetch the newest issuance, load every pending snapshot, rebuild silver. `--from-raw` fetches nothing and starts at raw to bronze |

Every step returns a `PipelineStepResult` carrying `name`, `status`
(`success` / `skipped` / `failed`) and a `detail` string. The command's exit
code is derived from the list, not from whether the process reached the end.
The steps are persisted to `metadata.pipeline_run_log` under
`pipeline_name = "jma_forecast"`, keyed by one `run_id` that every layer also
stamps as `execution_id` on what it writes.

Design background: `docs/design/jma-forecast.md`.

---

## 1. Orchestrated run (`run-jma-orchestrator`)

```mermaid
flowchart TD
START(["run-jma-orchestrator"]) --> RAW
RAW["1. source_to_raw<br/>JMAForecastScraper<br/>GET forecast/office.json, 10 offices"]
RAW --> OFFICE{"each office"}
OFFICE -->|"sha256 matches<br/>the manifest"| OSKIP(["skipped"])
OFFICE -->|"new bytes"| OSAVE(["saved<br/>raw object + ingestion log row"])
OFFICE -->|"HTTP, non-JSON<br/>or storage error"| OFAIL(["failed, other offices go on"])
OSKIP --> RAWSTEP
OSAVE --> RAWSTEP
OFAIL --> RAWSTEP
RAWSTEP{"fold into one step"}
RAWSTEP -->|"any office failed"| RFAIL(["failed"])
RAWSTEP -->|"none failed, one saved"| ROK(["success"])
RAWSTEP -->|"all skipped"| RSKIP(["skipped"])
RFAIL --> BRONZE
ROK --> BRONZE
RSKIP --> BRONZE
BRONZE["2. raw_to_bronze<br/>every snapshot the ingestion log lists as pending<br/>one Iceberg append, one log rewrite"]
BRONZE --> BRES{"result"}
BRES -->|"exception, e.g. a snapshot<br/>that does not flatten"| BFAIL(["failed"])
BRES -->|"0 rows, nothing pending"| BSKIP(["skipped"])
BRES -->|"rows appended"| BOK(["success, rows=N"])
BFAIL --> HOLD(["silver skipped:<br/>bronze failed"])
BSKIP --> RANGE
BOK --> SILVER
RANGE{"silver range<br/>named?"}
RANGE -->|"no"| SSKIP(["skipped:<br/>nothing new"])
RANGE -->|"--from-date given"| SILVER
SILVER["3. bronze_to_silver<br/>DuckDB iceberg_scan pivot<br/>PyIceberg window replace"]
SILVER --> TABLES[/"silver.jma_forecast_daily<br/>silver.jma_forecast_pop<br/>silver.jma_forecast_temp<br/>silver.jma_area_mapping"/]
TABLES --> VERIFY{"verify_jma_silver_writes"}
VERIFY -->|"a forecast table wrote nothing,<br/>or the mapping is not 10 rows"| SFAIL(["failed"])
VERIFY -->|"all four written"| SOK(["success"])
HOLD --> LOG
SSKIP --> LOG
SFAIL --> LOG
SOK --> LOG
LOG["record_pipeline_run<br/>metadata.pipeline_run_log"]
LOG --> DONE(["list of PipelineStepResult<br/>exit non-zero if any step failed"])
classDef step fill:#2a78d6,stroke:#1a4d8f,color:#ffffff
classDef ok fill:#1baf7a,stroke:#12805a,color:#ffffff
classDef skip fill:#8a8a8a,stroke:#5c5c5c,color:#ffffff
classDef bad fill:#eb6834,stroke:#a8461f,color:#ffffff
classDef data fill:#f2f2f2,stroke:#999999,color:#222222
class RAW,BRONZE,SILVER,LOG step
class OSAVE,ROK,BOK,SOK,DONE ok
class OSKIP,RSKIP,BSKIP,SSKIP,HOLD skip
class OFAIL,RFAIL,BFAIL,SFAIL bad
class OFFICE,RAWSTEP,BRES,RANGE,VERIFY,TABLES data
```

### What the diagram is saying

**`skipped` is a normal outcome.** The API only ever serves the newest
issuance, which stays the newest for about six hours, so most runs find
unchanged bytes. A run that saves nothing, loads nothing and rebuilds nothing
has done the right thing, and still writes its three step rows to the run log.

**A failed office fails the step but not the run.** The JSON API cannot serve
an issuance again once a newer one replaces it, so the step reports `failed`
(and the exit code follows). The other offices' snapshots are already saved, so
bronze still loads them.

**Only a bronze failure holds silver back.** Bronze appends every pending
snapshot in one transaction, so a snapshot that is not valid JSON stops all of
them, and every later snapshot waits behind it. Nothing is quarantined or
retried: the failed step's `detail` carries the error naming the object, and
the non-zero exit is the alarm. Rebuilding silver from a bronze that is
missing snapshots would hide the gap, so silver reports `skipped` instead.

**Row steps record what they moved.** `raw_to_bronze` stores the rows it
appended and `bronze_to_silver` the rows written across the four silver tables
as `actual_row_count`, so the run log answers "how many rows reached silver"
without opening the tables. `expected_row_count` stays unset: the JMA silver
result carries no staged count to compare against (see the verification note
below).

**Silver runs when bronze gained rows, or a range is named.** Its default
window is every `forecast_date` bronze holds (about 1.45M bronze rows a year,
cheap to rescan), so there is no per-day scope to infer as in OCCTO.
`--from-date` / `--to-date` / `--target-date` force a rebuild of that
`forecast_date` window even when nothing new arrived, for example after a fix
to the pivot SQL.

**Silver is verified by what each table wrote.** `verify_silver_row_counts()`
needs a staged count that the JMA silver result does not carry, so
`verify_jma_silver_writes()` checks the outcome instead: `daily`, `pop` and
`temp` must each have written rows, and the mapping (built from `JMA_OFFICES`,
not from bronze) must hold exactly one row per office. A silver run that
follows new bronze rows has no legitimate empty table.

---

## 2. Scheduling

Raw collection and bronze / silver run as separate workflows, so that
collection never depends on the catalog DB. The bronze / silver job runs
`run-jma-orchestrator --from-raw`: step 1 is recorded as `skipped`, and silver
is rebuilt even when bronze gained no rows, because re-running the job is how a
silver failure is recovered.

| What runs | Started by | When (JST) | Steps |
|---|---|---|---|
| Cloudflare Worker (`infra/cloudflare/jma-dispatch/`) | its cron | every ten minutes for the hour after each issuance | saves the forecast JSON to raw; dispatches `jma-forecast.yml` only if that fell short |
| `jma-forecast.yml` | the Worker, plus a sparse `schedule` as backup | :10 and :40 of 05 / 11 / 17 for the backup | `scrape-jma-forecast` (JSON, raw only) |
| `jma-xml.yml` | `schedule` | 05:20 / 11:20 / 17:20 and 18:30 | `scrape-jma-xml` (XML feed, raw only) |
| `jma-pipeline.yml` | `schedule`, or by hand | 19:20 | `restore-catalog`, `run-jma-orchestrator --from-raw`, `backup-catalog` |

GitHub starts `schedule` runs late or drops them, so these times are nominal.
The operating detail is in `docs/pipelines/jma.md`.

Without `--from-raw` the command runs all three layers by hand. Two things
to know when doing so:

- **It writes the catalog.** Check that no catalog-writing workflow is running
  and run `restore-catalog --force` first. The ingestion log itself is safe to
  write concurrently (issue #210).
- **Catching up is free.** Snapshots stay pending in raw until bronze loads
  them, so a dropped or late `jma-pipeline.yml` run loses nothing: the next one
  takes them all.

---

## Related documents

- `docs/design/jma-forecast.md` — the decisions behind each layer
- `docs/architecture/pl_jepx_spot_price_design.md` — the orchestrator this one is modelled on
- `docs/architecture/pipeline_flow.md` — stage contracts, source-agnostic
- `docs/architecture/data_model.md` §4 — the bronze / silver tables this pipeline writes
