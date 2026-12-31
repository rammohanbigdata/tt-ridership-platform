# Shared ridership analytics on Databricks

Take-home for **Manager, Data Platforms**: a bronze → silver → gold pipeline for three pilot clients and both source systems (ShuttleOps JSON and RideLink CSV), deployed with Databricks Asset Bundles and GitHub Actions.

**Production patterns, pilot scale.** The code runs as it would in production: incremental, idempotent, quality-gated, deployed as code. The infrastructure is what Free Edition offers. [What changes for real production](#what-changes-for-real-production) is listed at the end.

## Results

| Question | Answer |
|---|---|
| **(a) October billable boardings vs the closed invoice** | Data received by the Nov 3 close reproduces the invoice **exactly**: RVU 21,494 · HHS 8,365 · CCT 2,546. Files that arrived later add **131 boardings ($242.35)**: RVU +56, HHS +50, CCT +25. They are shown to Finance as adjustments; the closed month is unchanged. |
| **(b) Top 3 route-hours by peak occupancy %, last week (Nov 2–8)** | All Riverton **R1 Campus Loop**: Nov 7 8 AM **237.5%** (57 on a 24-seat bus); Nov 4 8 AM and Nov 6 noon tied at **212.5%**. Grouped by hour of day instead: R1 at 8 AM, noon and 7 AM. |
| **(c) HHS week-over-week boardings** | 9,807 (Oct 26 – Nov 1) → 9,796 (Nov 2 – 8): **−11 (−0.1%), flat**. The second week still has 30 incomplete trips, so it may rise as late data lands. |

SQL and output: [`results/summary.md`](results/summary.md), each query under its answer (from [`results_report.py`](ridership_pipeline/reporting/results_report.py)) · how each number is built: [decision log](docs/decision_log.md).

## Read in this order

1. **[Architecture](docs/architecture.pdf)** (4 pages; [HTML](docs/architecture.html)): diagram, curated tables, orchestration, deployment, governance, what v1 leaves out.
2. **[Decision log](docs/decision_log.md)**: all nine questions, each with decision, rejected alternative, tradeoff, and what would change my mind. Ends with the open questions for stakeholders.
3. **[Data quality findings](docs/data_quality_findings.md)**: every issue, with counts from the pipeline, handling, and whether it is a defect or a real signal.
4. **[Governance](docs/unity_catalog_governance.sql)**: Unity Catalog layout, grants, client row filter, PII masks, Genie scope.
5. **[Results](results/summary.md)** and the **[AI note](docs/ai_note.md)**.

## Run it

**→ [How-to Guide](docs/how_to_guide.md)**: run it in your own Databricks Free Edition workspace by adding a few GitHub secrets. It ends with the runbook for operating it.

| Workflow | When | What it does |
|---|---|---|
| [CI](.github/workflows/ci.yml) | Every PR and push | Lint and the fast checks (config, generated jobs, cleansers) in seconds, then the unit tests on a small Spark/Delta session; bundle validation of dev and prod. Read-only token, a newer commit cancels the older run, the Databricks CLI action pinned by commit |
| [Databricks](.github/workflows/deploy_databricks.yml), action `deploy` | Push to `main` (dev), or manual (dev/prod) | Deploy bundle → create schemas → upload data → run pipeline → results on the run's summary page |
| [Databricks](.github/workflows/deploy_databricks.yml), action `teardown` | Manual, with confirmation | Drops everything the deployment created |

The pipeline runs only on Databricks. The unit tests run in CI (`pip install -r requirements.txt`, then `pytest tests`).

## What is tested

Every Databricks run checks itself, and a failed check stops the run before anyone reads the numbers:

- **Integrity gate:** the cleansed tables are not empty and no stop visit appears twice.
- **Reconciles to the invoice:** October from data received by the close equals the invoice for every client.
- **Closed month never moves:** a closed month is insert-only; late riders go to `finance.billing_adjustments`.
- **Ops and Finance agree:** monthly boardings match across the two tables.
- **Re-runs change nothing:** every write is a `MERGE` on the event key or a rebuild of only the changed dates.
- **The close job refuses to overwrite** a closed month.

Unit tests cover each data issue: counts sent as text, new payload fields, 1970 timestamps, UTC-to-local conversion, GPS stop inference, quarantine rules, RideLink's unreliable `RecordID`, RideLink rows attributed to one client by file name, the Nov 1 DST hour, vehicle capacity history, trip load and counter errors, and `MERGE` idempotency.

## Catalogs and schemas

One Unity Catalog catalog per medallion layer and environment, with one schema per source or domain:

| Catalog (prod / dev) | Medallion layer | Schemas |
|---|---|---|
| `raw_prod` / `raw_dev` | bronze: files and rows as delivered | `landing` (volume), `shuttleops`, `ridelink`, `reference`, `badge_taps` |
| `cleansed_prod` / `cleansed_dev` | silver: typed, deduplicated, checked; one table per source | `ridership` (`shuttleops_stop_event`, `ridelink_stop_event` and their quarantine tables), `reference` (dims, invoices), `badge_taps` |
| `curated_prod` / `curated_dev` | gold: what dashboards, Finance and Genie read | `operations`, `finance`, `audit` |

For example `cleansed_prod.ridership.shuttleops_stop_event`. Code and step names keep the medallion terms (bronze, silver, gold).

The pipeline creates only tables. Catalogs, schemas, the landing volume and every grant are created at deploy time by the workflow's *Platform setup* step, with a separate platform-admin credential (IaC-lite: declarative, idempotent, seconds per deploy; Terraform in real production). Every step creates the pipeline's audit tables if they are missing. The pipeline principal gets `USE`, `CREATE TABLE`, `SELECT`, `MODIFY` on its schemas and `READ`/`WRITE` on the landing volume, nothing more.

## Built for large data

Every run costs what arrived, not the history kept:

| Step | How it stays incremental |
|---|---|
| Jobs | One framework for every job: each task runs one step through the same entry point, and every job is declared in the `jobs` section of the config. An ingestion job per source (each reference file and each event feed), started when its files land: raw, then its own cleansed table, the only dependency between tasks. A separate transformation job (the business logic, cleansed to curated) starts when a cleansed table it reads changes; it depends on no ingestion job. No files, no run. Sources are isolated: each owns its tables, and a failing source never holds up another. The full run (used by deploys) only starts those jobs, which queue rather than overlap, so each table has one writer. Every job times out and emails the team on failure |
| Arrival order | A reference change rebuilds the curated dates it affects, so files can land in any order |
| Raw (bronze) | Auto Loader reads each event file once; row counts come from stream progress, never a table count. Reference files are hashed in chunks and looked up in the small `reference_file_versions` log |
| Reference (silver) | Rebuilt only when a file version or definition changed; current versions are read with data skipping on `_ingested_at` |
| Stop events (silver) | One table per feed; reads raw rows after a watermark; the `MERGE` is limited to the batch's service dates |
| Badge taps (silver) | Same watermark and date-limited, insert-only `MERGE` |
| Quality gate | Checks only rows changed since the last gold run (plus one narrow key lookup) |
| Gold and Finance | Rebuild only the changed service dates and their months (`replaceWhere`); reconciliation from the small month tables |
| Layout | Liquid clustering on the fact, quarantine, badge taps and gold tables (`service_date`, `client_code`); predictive optimization compacts them |

## Layout

One class per module; the file name says what the class does. Every method has a docstring. Wrong inputs fail at once, and every failure raises a `PipelineError` naming the step, the table or file, and the next action; errors are logged and never swallowed, so the job fails at the right task.

```
databricks.yml                Asset Bundle: variables, dev/prod targets (the jobs come from resources/)
resources/generated_jobs.yml  every Databricks job, generated from the config (pipeline_cli.py bundle-jobs)
databricks_job_entrypoint.py  the notebook every job task runs: reads its parameters, runs one pipeline step
pipeline_cli.py               deploy tools: stage the sample for upload, print platform SQL, write the jobs file
sample_data/                  the take-home sample zip
ridership_pipeline/
  config/
    pipeline_config.yml         pipeline settings: quality limits, billing default, and the sources: every input
                                dataset (path, format, contract, raw/cleansed tables, keys, checks, history, cleansing)
  common/                       shared building blocks
    pipeline_settings.py        PipelineSettings      one deployment's settings: table names, paths, limits, validation
    pipeline_config_loader.py   PipelineConfigLoader  loads pipeline_config.yml and checks every section
    source_definition.py        SourceDefinition      one configured input dataset (plain data)
    source_config_validator.py  SourceConfigValidator checks the sources section and builds the SourceDefinitions
    pipeline_error.py           PipelineError         the one error type: what failed, in which step, what to do
    delta_table_store.py        DeltaTableStore       idempotent writes (MERGE, replaceWhere) and watermarks
    platform_setup_statements.py
                                PlatformSetupStatements  the CREATE and GRANT statements a platform admin runs:
                                                      catalogs, schemas, volume, least-privilege pipeline grants
  ingestion/                    the ingestion job: landing -> raw -> cleansed (one feed at a time)
    raw_ingestion.py            RawIngestion          every configured source as delivered, all text, judged nothing:
                                                      events read once (Auto Loader / unseen-file batch), reference
                                                      files on content change
    cleansed_event_builder.py   CleansedEventBuilder  every source check runs here: new raw rows vs the contract, then
                                                      clean, deduplicate, batch checks, MERGE on event_key, quarantine
    stop_event_cleanser.py      StopEventCleanser     any stop-event feed -> stop_event columns, from its config's cleansing
                                                      block (column map, time zone, event key, stop and date fixes)
    deduplicated_event_table_builder.py
                                DeduplicatedEventTableBuilder  any other event feed (badge taps) -> its table,
                                                      from its keys and consistency checks in config
    cleansed_reference_builder.py
                                CleansedReferenceBuilder  current version of each reference file -> checked,
                                                      typed dims and invoices; type-2 history; skipped if unchanged
  transformation/               the transformation job: cleansed -> curated (business logic)
    curated_table_builder.py    CuratedTableBuilder   trip loads, Ops and capacity tables, billing, month close
  data_quality/                 recording checks, and the checks on our own outputs
    quality_check_recorder.py   QualityCheckRecorder  records check results to curated.audit.dq_results, stops on failure
    curated_quality_checks.py   CuratedQualityChecks  checks on our own outputs: integrity gate before curated,
                                                      reconciliations, freshness (source data is judged in cleansed)
  reporting/                    answers
    results_report.py           ResultsReport         SQL for questions (a), (b), (c) -> summary.md
  orchestration/                running it
    pipeline_step_runner.py     PipelineStepRunner    runs one step (every job task), or the full pipeline in order
    databricks_job_generator.py DatabricksJobGenerator  writes every Databricks job (per-source ingestion, transformation,
                                                      full run, ...)
                                                      to resources/generated_jobs.yml from the config
tests/
  test_data_issue_handling.py one unit test per data issue
  test_pipeline_end_to_end.py the real sample: invoice match, re-runs, incremental = all at once
  test_error_handling.py      bad settings and source definitions, unknown steps, missing tables, bad dates,
                              bad reference files and missing clients fail with clear messages; unchanged
                              reference files are not reloaded
  test_job_generator_and_config.py  no Spark, seconds: generated jobs (one per feed, full run only starts jobs,
                              queue, timeout, alerts), committed jobs file matches config, generic cleansers (no vendor-named code)
docs/                         architecture, decision log, findings, governance SQL, how-to guide, AI note
results/                      summary.md (answers, their SQL, flagged checks), dq_results.csv (every check)
.github/workflows/            ci.yml (lint, fast checks, tests, bundle validate), deploy_databricks.yml (deploy / teardown)
```

## What changes for real production

| Here (Free Edition) | Production |
|---|---|
| One workspace for dev and prod; the catalogs are told apart by their suffix (`curated_dev`, `curated_prod`) | A workspace per environment (`workspace.host` per target), same catalogs |
| A service principal signs in with an OAuth secret stored in GitHub secrets (personal token as a fallback) | The same service principal, signed in with GitHub OIDC federation, so no secret is stored at all |
| Prod jobs run as the service principal (`run_as`), whoever deploys | The same, and people have no write access in prod |
| Failure and duration alerts are job emails to `ALERT_EMAIL` | Alerts routed to on-call, plus a dashboard over `curated.audit.dq_results` and the system tables (runs, cost) |
| Sample zip committed to a private repo | Sources deliver to cloud storage; Auto Loader reads it directly |
| Platform objects (catalogs, schemas, volume, grants) created by a deploy step with a platform-admin token | The same objects in Terraform (Databricks provider), applied by a platform pipeline with its own privileged principal |

The dashboard and Genie space are designed (see the architecture) but are not built in this submission. Their data (`curated.operations.ops_route_stop_hour`, `curated.operations.route_day_capacity`) and access rules are.
