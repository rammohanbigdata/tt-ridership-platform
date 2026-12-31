# How to run it

You only need free things: a GitHub account, a free Databricks workspace, and GitHub Actions. You change settings in one place, and you never edit the code.

The pipeline runs only on Databricks. **Part A** sets it up, in about 15 minutes. Part B shows what runs when, Part C explains the settings file, and Part D shows how to add a new client or source.

## A. Run it on Databricks (with GitHub Actions)

### 1. Make a free Databricks workspace

Sign up at <https://www.databricks.com/learn/free-edition>. When your workspace opens, copy its web address from the browser. It looks like `https://dbc-1234abcd-5678.cloud.databricks.com`. This is your **host**.

### 2. Make a robot account for the pipeline

The pipeline runs as a **service principal**: a robot account, not a person. That way no one's personal login owns the jobs, and access can be given or taken away in one place.

1. In Databricks, click your profile (top right) → **Settings** → **Identity and access** → **Service principals** → **Manage** → **Add service principal** → **Add new**. Call it `tt-ridership-pipeline`.
2. Open it → **Configurations**, and tick **Workspace access** (and **Databricks SQL access**).
3. Open **Secrets** → **Generate secret**. Copy the **Client ID** and the **Secret**. The secret is shown only once, so save it now.

**Who creates the catalogs and schemas?** Not the pipeline, and not you by hand. The pipeline only creates tables. The first step of every deploy, *Platform setup*, creates the catalogs, schemas, the landing folder and the robot's permissions, using a separate admin login. Every statement is safe to run again, so each deploy takes seconds. On the free workspace you are the admin: make a personal access token (your profile → **Settings** → **Developer** → **Access tokens**) and use it as `PLATFORM_TOKEN` in step 4. The robot only gets what it needs: it can read and write its own tables and the landing folder, and nothing else. To see the exact statements, run `python pipeline_cli.py platform-sql --help`.

> **No "Service principals" page, or "Generate secret" fails?** The free workspace may not support robot accounts. Use a personal access token instead (your profile → **Settings** → **Developer** → **Access tokens** → **Generate new token**) and save it as `DATABRICKS_TOKEN` in step 4. The jobs then run as you; everything else works the same.

### 3. Get the code

Fork the repository into your GitHub account, or make your own private copy if it was shared privately.

### 4. Make the environments and add the secrets

Everything that is different between test (`dev`) and live (`prod`) comes from GitHub, never from the code. In GitHub: **Settings** → **Environments** → **New environment**. Do this twice, once called `dev` and once called `prod`. In each one, under **Environment secrets**, add:

| Secret | What to put in it |
|---|---|
| `DATABRICKS_HOST` | The workspace address from step 1 (on the free workspace, both use the same one) |
| `DATABRICKS_CLIENT_ID` | The robot's Client ID from step 2 |
| `DATABRICKS_CLIENT_SECRET` | The robot's Secret from step 2 |
| `DATABRICKS_TOKEN` | *Only* if you used a personal token instead of a robot in step 2; leave it out otherwise |
| `PLATFORM_TOKEN` | The admin token from step 2, used only by *Platform setup*. (Or `PLATFORM_CLIENT_ID` and `PLATFORM_CLIENT_SECRET` for an admin robot) |

`TT_DATA_URL` is needed *only if* the sample zip (`sample_data/tt_take_home_data.zip`) is not in the repository. Put a direct download link to the zip in it. You can add it once as a repository secret, and both environments will use it.

### 5. Set each environment's variables

On the same page, under **Environment variables**. Most have a default, so on the free workspace you only need `ALERT_EMAIL`.

| Variable | Default | What it does |
|---|---|---|
| `ALERT_EMAIL` | none, **required** | Who gets an email when a job fails or runs too long. Use a team email, not one person. The deploy stops without it |
| `ENVIRONMENT` | `dev` or `prod` | Added to every catalog name: `raw_dev`, `cleansed_dev`, `curated_dev` |
| `SQL_WAREHOUSE_ID` | the first one | The SQL warehouse that *Platform setup* uses (the free workspace has one) |
| `TRIGGER_PAUSE_STATUS` | `UNPAUSED` | `PAUSED` stops jobs from starting by themselves when files arrive or tables change |
| `SCHEDULE_FALLBACK_PAUSE_STATUS` | `PAUSED` | `UNPAUSED` runs everything at 5:00 AM Central, for a workspace where jobs can't start by themselves |
| `PLATFORM_READERS` | none | Your email or a group. It can read every table except the landing folder and rider data, so you can look at what the robot built |

Settings that are the same everywhere (quality limits, the billing rate, the sources) live in [`ridership_pipeline/config/pipeline_config.yml`](../ridership_pipeline/config/pipeline_config.yml). Part C explains each one. Change them there and deploy again. If a setting is missing or unknown, the run stops and says which one.

To deploy from your laptop instead, sign in to the workspace and pass the same values, for example `databricks bundle deploy -t dev --var environment=dev --var alert_email=team@example.com`. If you leave out `--var environment`, the deploy stops on purpose.

### 6. Optional: protect prod

**Settings** → **Environments** → `prod` → add yourself as a **required reviewer**. Then every prod deploy waits for your approval. Leave `dev` without rules.

### 7. Deploy and run

**Actions** tab → **Databricks** → **Run workflow** → action `deploy`, target `dev` → **Run workflow**.

What the workflow does, in order:

1. *Platform setup* creates any missing catalogs, schemas and the landing folder, and gives the robot its permissions.
2. It checks and deploys all the jobs.
3. It uploads the sample files.
4. In `dev`, jobs don't start by themselves, so it runs the "run everything" job. That starts each source's job (reference files first), then the business-logic job. In `prod`, the jobs start by themselves when the files land.
5. Only on the very first deploy: Databricks accepts the business-logic job's "a clean table changed" trigger only once those tables exist. So the first deploy adds the job without it, and deploys once more at the end to add it.
6. It writes the results on the run's **Summary** page.

It takes about 10 to 15 minutes, mostly waiting for Databricks to start up.

### 8. See the results

- **In GitHub:** open the run → **Summary**. The three answers from the brief, and every flagged check, are there.
- **In Databricks:** **Catalog** → `curated_dev` → `operations`, `finance` or `audit`. Or **Jobs & Pipelines**, to see each job's steps and logs.
- **The SQL behind the answers** is under each answer, on the Summary page and in `/Volumes/raw_dev/landing/files/results/summary.md`. The copy in this repository, `results/summary.md`, is from an earlier run.

### 9. Turn on the access rules (once, by the admin)

The deploy already created the catalogs, schemas and the pipeline's own permissions (step 7). Those run automatically on every deploy, so you never run them by hand.

The rules about **who can see what** are different. They are in [`docs/unity_catalog_governance.sql`](unity_catalog_governance.sql), and the admin runs them **once**, after the first pipeline run. They include:

- the filter that lets each client see only its own rows;
- hiding rider email and badge ID;
- read access for the Ops, Finance, account-manager and client groups.

They must run after the first pipeline run, because the filter is added to tables that have to exist first. Run them again after a teardown (it deletes the tables, and their filters with them) or when the rules change. Every statement is safe to run twice.

Before you run it:

- **Make the groups first.** For example `tt_ops`, `tt_finance` and `client_ops` must already exist in your account.
- **Put the jobs' identity in `tt_pipeline`.** That is the robot, or you if the jobs run with your token. Otherwise the client filter hides rows from the pipeline itself.
- **Change `_prod` to `_dev`** to run it for dev, for example `curated_prod.operations` becomes `curated_dev.operations`.

To give a new client's team access later, you don't run the file again: add one row to the client-access table and make one group (Part D).

### 10. Optional: deploy to prod

**Databricks** → action `deploy`, target `prod`. If you did step 6, it waits for your approval. After the first prod run, do step 9 for prod too. Prod gets its own catalogs, `raw_prod`, `cleansed_prod` and `curated_prod`, next to the `_dev` ones.

### 11. Clean up

**Actions** → **Databricks** → action `teardown`, target `dev`, and type `dev` in `confirm_teardown` to confirm. This deletes the pipeline's tables (including the audit tables), the file-reading checkpoints and the jobs. The catalogs, schemas, landing folder and uploaded files stay, because they belong to the admin. Run **deploy** afterwards to start again.

### If something goes wrong

| What you see | What to do |
|---|---|
| `Error: no host` or `401` | Check the secrets. The robot's secret or the token may have expired |
| `more than one authorization method configured` | Only one way to sign in may be set. Remove `DATABRICKS_TOKEN` if you also have the robot's secrets |
| The log says "Signing in with a personal token" | The robot's secrets are missing. It still works, but the jobs run as you |
| You can't see the tables in Catalog Explorer | The robot owns them. Put your email in `PLATFORM_READERS` and deploy again |
| `Platform setup failed on: CREATE CATALOG …` | The admin login may not create catalogs. Use a workspace admin's token as `PLATFORM_TOKEN` |
| `Add the platform admin credential` | Add `PLATFORM_TOKEN` to the environment's secrets |
| `Platform setup failed on: …` | The admin login is missing a permission, or the SQL warehouse is stopped. The message names the statement |
| `PERMISSION_DENIED: CREATE TABLE` in a job | A schema was deleted or a permission removed. Run **deploy** again |
| `No clients file has been ingested` (or another reference list) | The file is not in its folder, for example `/Volumes/raw_dev/landing/files/reference/clients/`. Run **deploy** again, which uploads every sample file |
| A job fails at `integrity_gate` | The safety check worked: the combined tables are empty, or a record appears twice. The job's output lists which check failed |
| A run is slow or stopped by limits | The free workspace has daily limits. Wait, then run again; it is always safe to repeat |

## B. What runs when (Central time)

| When | What runs | If it fails |
|---|---|---|
| A file lands | That source's job (one per source: clients, routes, stops, vehicles, invoices, ShuttleOps, RideLink, badge taps). It copies the file into raw, then cleans it, but only if the copy worked. Each source has its own folder, so a file starts only its own job | Email to `ALERT_EMAIL` |
| A clean table changes | The business-logic job, 5 minutes after the last change and at most every 15 minutes. It runs a safety check, builds the Ops and Finance tables for the days that changed, checks they add up, and writes the results | Email; yesterday's numbers stay in place |
| 6:30 AM | The freshness check: did every client send data for yesterday, in its own time zone? | The email names the missing clients and dates |
| 5:00 AM (switched off) | Runs everything, only for a workspace where jobs can't start by themselves | Email |
| Month end | The close job, started by Finance with `month = YYYY-MM` once the bill is final. It saves the month's number once and refuses to overwrite it. Late riders then show in `finance.billing_adjustments` | Email |

The "run everything" job can start at any time. It doesn't do the work itself; it starts the other jobs, and they take turns, so nothing is written twice at once. If a step fails, its output says which step and what to do next, and every step is safe to run again. Failed checks are saved in `curated_dev.audit.dq_results` (or `curated_prod`).

## C. The settings file

All settings that are the same in every environment live in one file: `ridership_pipeline/config/pipeline_config.yml`. It is checked every time the pipeline starts. If a setting is missing, unknown or the wrong type, the run stops and lists every problem.

### General settings

| Setting | What it does | Example |
|---|---|---|
| `data_quality.max_quarantine_percent` | If more rows than this are put aside, the batch is not added and the run stops (it's probably a bad file) | `1.0` (1%) |
| `data_quality.max_stop_distance_meters` | How far away a stop can be when we guess a missing stop from GPS | `150` |
| `billing.default_rate_per_boarding` | The price per rider, used only when no bill gives the rate | `1.85` |
| `auto_loader_options` | Extra options for reading new files on Databricks. `{}` for none | `cloudFiles.maxFilesPerTrigger: 1000` |
| `curated_cluster_by` | How each curated table is sorted on disk, so filters by client and date are fast | `route_day_capacity: [service_date, client_code]` |
| `alerts` | The email every job sends on failure (from `ALERT_EMAIL`), the time limit, and when a run counts as slow | `timeout_minutes: 120` |

### Jobs

Every Databricks job is written in the `jobs` section, and the job file is made from it with `python pipeline_cli.py bundle-jobs`. The CI check fails if the job file and the settings disagree.

| Setting | What it does | Example |
|---|---|---|
| `tasks` | The steps of the job, in order; each runs only if the one before worked | `[integrity_gate, curated, curated_checks, results]` |
| `one_job_per_source: true` | Makes one job for every source | `ingestion` becomes `tt_ridership_ingestion_ridelink`, and so on |
| `runs_jobs` | A job that starts other jobs instead of doing steps itself | `full_run` starts `ingestion`, then `transformation` |
| `file_arrival`, `table_update`, `schedule` | When the job starts: a file lands, a table changes, or a fixed time (use only one) | `schedule: {cron: "0 30 6 * * ?"}` |
| `max_retries`, `timeout_minutes` | How often to retry, and the time limit for this job | `max_retries: 2` |

### Each source

Every source is written once in the `sources` section.

| Setting | What it does | Example |
|---|---|---|
| `type` | `event`: files that keep arriving, each read once. `reference`: lists that get replaced, read again only when they really change | `event` |
| `path`, `file_pattern` | The source's own folder, and which file names to read there | `landing/ridelink`, `*.csv` |
| `format` | `csv`, or `json_lines` (one JSON record per line) | `json_lines` |
| `raw_table`, `cleansed_table` | Where the source lands in raw, and its clean table | `ridelink.ridelink` |
| `fields` | The columns we expect. A new column is a warning; a missing one stops that source's cleaning step | `[RecordID, VehNum, ...]` |
| `quarantine_table` | Event sources only: where unusable rows are put aside | `ridership.ridelink_quarantine` |
| `conforms_to: stop_event` | Event sources only: the clean table uses the shared stop-visit columns, so it is combined with the others | |
| `client_from_file_prefix` | For sources whose rows don't say the client: the start of the file name tells us | `RideLink_APC_Export_: CCT` |
| `contains_personal_data: true` | Nobody gets read access by default (badge taps) | |
| `cluster_by` | How the clean table is sorted on disk | `[service_date, client_code]` |
| `optional_fields`, `required` | Reference only: columns a file may leave out, and whether having no file yet is normal | `required: false` for invoices |
| `types`, `unique_keys`, `checks` | Reference only: column types, columns that must be unique, and rules every row must meet | `unique_keys: [[client_code, stop_id]]` |
| `history: snapshot` | Reference only: keep every version, dated by the date in the file name | the bus lists |
| `derived_columns` | Reference only: new columns worked out from others | `total_capacity: seated + standing` |

### How a source is cleaned (`cleansing`)

Every event source has a `cleansing` block. It says how to clean that source, so no code is written for one vendor.

| Setting | What it does | Example |
|---|---|---|
| `columns` | Which raw column becomes which stop-visit column | `vehicle_id: VehNum` (RideLink calls the bus number `VehNum`) |
| `timestamp` | Which column holds the time, and whether it is world time (`utc`) or the client's local time (`client_local`) | `{column: ActivityDateTime, zone: client_local}` |
| `timestamp.fallback_date_from_trip_id` | If the time is broken (like 1970), take the date from the trip ID | ShuttleOps |
| `stop_id.pad_to` | Add back lost zeros at the start of a stop code | `4` turns `859` into `0859` |
| `stop_id.infer_from_gps` | If the stop is missing, use the nearest stop on the route, from GPS | ShuttleOps |
| `event_key` | Which columns tell one stop visit apart from another | RideLink: bus, route, run, stop and time |
| `deduplicate`, `keep_columns` | For other event sources (badge taps): how to find copies, and which columns to keep | |

## D. Adding a client or a new source

Every input is written once in the settings file, so adding things is mostly data and settings, not code. Pick the case you need and follow its steps.

**Where files go.** Every file is put in its source's folder in the landing volume, for example `/Volumes/raw_prod/landing/files/reference/clients/` (use `raw_dev` for dev). In prod, a new file starts its source's job by itself. In dev, jobs don't start by themselves: run the source's job, or **deploy** again.

### Add a client that uses ShuttleOps

ShuttleOps puts the client code in every record, so only the reference lists change.

1. Open `clients.csv` and add one row: the client code, its name, its time zone and its system. For example: `MTR,Metro Rides,America/Chicago,shuttleops`. You can also add the columns `service_start_date` and `service_end_date` to the file. A start date stops the freshness check from expecting data before the client starts.
2. Add the client's routes to `routes.csv` and its stops to `stops.csv`.
3. Add its buses to the next bus list, `vehicles_snapshot_YYYY-MM-DD.csv`, with the date the list starts.
4. Put the changed files in their folders (`reference/clients/`, `reference/routes/`, `reference/stops/`, `reference/vehicles/`).
5. Each file starts its own job. The job checks the file first. If something is wrong, for example a stop listed twice, it stops and keeps yesterday's list.
6. When ShuttleOps files with the new client code arrive, the client's numbers appear in the curated tables.
7. Give the client's team access: see *Give a client's team access* below.

### Add a client that uses RideLink

RideLink files don't say which client they belong to. We tell from the start of the file name, so each RideLink client needs its own file name.

1. Agree a file name start with RideLink for the new client, for example `MetroRides_APC_Export_`.
2. In `pipeline_config.yml`, under `sources` → `ridelink` → `client_from_file_prefix`, add one line: `MetroRides_APC_Export_: "MTR"`.
3. Commit the change and push it. The deploy puts the new setting in place. No code changes.
4. Straight after, do steps 1 to 4 of the ShuttleOps case above, with `ridelink` as the system in `clients.csv`.
5. Do 2 and 4 together. The clients job checks that every RideLink client has a file name start, and that every file name start has a client. Until both are in place, it stops and its message says what is missing.
6. When files named `MetroRides_APC_Export_…` arrive in `landing/ridelink/`, their rows go to the new client.
7. Give the client's team access (below).

### Give a client's team access

The access rules never name a client, so nothing in the SQL file changes.

1. Make a group for the client's team, for example `client_mtr_ops`, and add the people.
2. Add that group to the `client_ops` group. This gives it read access to the Ops tables.
3. Add one row to the access list, so the filter knows which client the group may see:
   `MERGE INTO curated_prod.governance.client_reader_groups ...` with the values `('MTR', 'client_mtr_ops')` (the same statement as in `docs/unity_catalog_governance.sql`).
4. Check it: as a member of the group, `SELECT DISTINCT client_code FROM curated_prod.operations.ops_route_stop_hour` must return only `MTR`.

### Add a route, a stop or a bus

1. Add the row to `routes.csv` or `stops.csv`. For a bus, send the next bus list, `vehicles_snapshot_YYYY-MM-DD.csv`.
2. Put the file in its folder. Its job checks it and loads it.
3. Old trips keep the bus details that were true on their day. A new bus list only changes trips from its date onwards.

### Add a column to a reference file

1. Add the column name to that source's `fields` in `pipeline_config.yml`. If it isn't text, also add it to `types`, for example `seated_capacity: int`.
2. Push the change, then send the file with the new column.

### Add a rule a reference file must follow

1. Add a condition under that source's `checks`, for example `capacity_above_zero: "seated_capacity > 0"`.
2. Push the change. From then on, a file that breaks the rule stops before anything is written, and yesterday's list stays.

### Add a new reference list

1. Add a new entry under `sources` with `type: reference`: its folder (`path`), file name (`file_pattern`), tables, columns (`fields`) and the columns that must be unique (`unique_keys`).
2. Run `python pipeline_cli.py bundle-jobs`. This writes its new job into `resources/generated_jobs.yml`.
3. Commit both files and push. The deploy creates the new job and its folder's trigger.
4. Put the first file in its folder.

### Add a new bus system

1. Add a new entry under `sources` with `type: event` and `conforms_to: stop_event`: its folder, file format, tables, the columns it sends (`fields`), and its put-aside table (`quarantine_table`).
2. Add its `cleansing` block (see *How a source is cleaned* in Part C):
    - `columns`: which of its columns is the bus, route, stop, time, riders on and riders off;
    - `timestamp`: which column holds the time, and whether it is world time or local time;
    - `event_key`: which columns tell one stop visit apart from another;
    - the fixes it needs, for example `stop_id: {pad_to: 4}`.
3. If its rows don't say the client, add `client_from_file_prefix`, as for RideLink.
4. Run `python pipeline_cli.py bundle-jobs`, commit both files and push.
5. The deploy creates its schema, its job and its folder's trigger, adds it to "run everything", and adds its clean table to what the business-logic job watches.
6. Add its clients in `clients.csv`, with the new system's name in `source_system`.
7. Code is needed only if the new system has a kind of problem we have no fix for yet. That fix is written once in the shared cleaner, and then any source can switch it on.

### Good to know

- Reference files are checked before anything is written. For example, a stop listed twice, a missing column, or a value that can't be read stops the run, and yesterday's lists stay as they were.
- Reference files are compared by their content, so an unchanged file is not read again. A changed file is saved as a new version, so the full history of every reference file stays in raw.
