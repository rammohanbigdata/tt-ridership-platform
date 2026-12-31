-- =============================================================================
-- Unity Catalog governance for the shared ridership product (production layout)
--
-- One catalog per medallion layer and environment, with one schema per source or domain:
--   raw_prod       raw: files and rows as delivered          (landing, shuttleops, ridelink,
--                                                              reference, badge_taps)
--   cleansed_prod  cleansed: typed, deduplicated, checked    (ridership, reference, badge_taps)
--   curated_prod   curated: what people and Genie read       (operations, finance, audit,
--                                                              governance)
-- Dev is the same with _dev: replace "_prod" with "_dev" to run it for dev.
--
-- WHAT RUNS AUTOMATICALLY, AND WHAT THE ADMIN RUNS ONCE
--   Automatic, every deploy: the catalogs, the pipeline's schemas, the landing volume and the
--     pipeline grants (USE / CREATE TABLE / SELECT / MODIFY). The deploy's Platform setup step
--     creates them from the config (`python pipeline_cli.py platform-sql`). They are repeated
--     in the "layout" and "grants" sections below so the whole design is in one place.
--   Once, by the platform admin, after the first pipeline run: this whole file. It adds what
--     the deploy does not: catalog owners, comments, tags, the governance schema, the
--     client-access tables, the row filter, the masks and the grants to the Ops, Finance,
--     account-manager and client groups. Run it after the first run because ALTER TABLE ...
--     SET ROW FILTER needs the tables to exist. Every statement is safe to repeat.
--   Again after a teardown (it drops the tables, and their filters and masks with them), and
--     whenever these rules change. The groups must already exist.
--   Later, when onboarding a client's readers: one INSERT row and one group (see below).
-- The pipeline itself never runs this file: it creates only tables, and owns only those.
--
-- Account groups (managed in the identity provider, synced to Databricks):
--   tt_platform_admins    owns the catalogs, schemas and volume; runs this file
--   tt_pipeline           holds one member: the tt-ridership-pipeline service principal,
--                         which GitHub Actions deploys with and the jobs run as. (Where the
--                         jobs run as a person, as on Free Edition without a service
--                         principal, that person goes in this group, or the row filter
--                         hides rows from the pipeline itself.)
--                         Grants go to the group, not the principal, so the principal
--                         can be rotated, and is_account_group_member() can check it.
--   tt_data_engineering   platform team (dev write, prod read)
--   tt_ops                internal operations: all clients' operational data
--   tt_finance            billing tables only
--   tt_account_mgmt       Genie / curated tables; sees only assigned clients
--   tt_privacy_approved   named people allowed to see rider identifiers
--   client_ops            every client's ops group is a member of this one group, so the
--                         grants below never name a client
--   client_rvu_ops, client_hhs_ops, client_cct_ops   each client's ops leads (in client_ops)
--
-- Onboarding a client's ops leads changes no SQL in this file and no pipeline code:
--   1. create the group client_<code>_ops in the identity provider and add it to client_ops;
--   2. INSERT INTO curated_prod.governance.client_reader_groups VALUES ('<CODE>', 'client_<code>_ops');
-- =============================================================================

-- ---------------------------------------------------------------- layout ----
CREATE CATALOG IF NOT EXISTS raw_prod      COMMENT 'Ridership raw: as delivered - production';
CREATE CATALOG IF NOT EXISTS cleansed_prod COMMENT 'Ridership cleansed: typed and checked - production';
CREATE CATALOG IF NOT EXISTS curated_prod  COMMENT 'Ridership curated: reporting and billing - production';
ALTER CATALOG raw_prod      OWNER TO `tt_platform_admins`;
ALTER CATALOG cleansed_prod OWNER TO `tt_platform_admins`;
ALTER CATALOG curated_prod  OWNER TO `tt_platform_admins`;

CREATE SCHEMA IF NOT EXISTS raw_prod.landing          COMMENT 'Volume with files as delivered';
CREATE SCHEMA IF NOT EXISTS raw_prod.shuttleops       COMMENT 'ShuttleOps APC events, raw JSON lines';
CREATE SCHEMA IF NOT EXISTS raw_prod.ridelink         COMMENT 'RideLink APC exports, every column as text';
CREATE SCHEMA IF NOT EXISTS raw_prod.reference        COMMENT 'Every version of every reference file';
CREATE SCHEMA IF NOT EXISTS raw_prod.badge_taps       COMMENT 'Riverton badge taps as delivered. Personal data.';
CREATE SCHEMA IF NOT EXISTS cleansed_prod.ridership   COMMENT 'Stop visits, one table per feed (shuttleops_stop_event, ridelink_stop_event), each with its quarantine';
CREATE SCHEMA IF NOT EXISTS cleansed_prod.reference   COMMENT 'Clients, routes, stops, vehicle history, invoices';
CREATE SCHEMA IF NOT EXISTS cleansed_prod.badge_taps  COMMENT 'Deduplicated badge taps. Personal data.';
CREATE SCHEMA IF NOT EXISTS curated_prod.operations   COMMENT 'Operational reporting tables (dashboards, Genie)';
CREATE SCHEMA IF NOT EXISTS curated_prod.finance      COMMENT 'Billing tables';
CREATE SCHEMA IF NOT EXISTS curated_prod.audit        COMMENT 'Data quality results, pipeline state';
CREATE SCHEMA IF NOT EXISTS curated_prod.governance   COMMENT 'Access mappings and policy functions';
CREATE VOLUME IF NOT EXISTS raw_prod.landing.files;

-- Rider data is tagged so it is discoverable and auditable.
ALTER SCHEMA raw_prod.badge_taps      SET TAGS ('data_classification' = 'pii');
ALTER SCHEMA cleansed_prod.badge_taps SET TAGS ('data_classification' = 'pii');

-- ------------------------------------------------- client access mapping ----
-- Who may read which client is data, not SQL: client ops groups and account-manager
-- assignments each live in a mapping table, changed by the platform admins and reviewed
-- like code. Neither mapping table has a row filter of its own: Unity Catalog refuses a
-- filter that reads a filtered table (UNSUPPORTED_NESTED_ROW_OR_COLUMN_ACCESS_POLICY).
CREATE TABLE IF NOT EXISTS curated_prod.governance.client_reader_groups (
  client_code STRING NOT NULL,
  group_name  STRING NOT NULL COMMENT 'account group whose members see this client'
) COMMENT 'Which group reads which client: one row per client ops group';

MERGE INTO curated_prod.governance.client_reader_groups AS existing     -- safe to repeat
USING (VALUES ('RVU', 'client_rvu_ops'), ('HHS', 'client_hhs_ops'), ('CCT', 'client_cct_ops'))
  AS wanted (client_code, group_name)
ON existing.client_code = wanted.client_code AND existing.group_name = wanted.group_name
WHEN NOT MATCHED THEN INSERT (client_code, group_name) VALUES (wanted.client_code, wanted.group_name);

CREATE TABLE IF NOT EXISTS curated_prod.governance.account_manager_clients (
  principal   STRING NOT NULL COMMENT 'user email, as returned by current_user()',
  client_code STRING NOT NULL
) COMMENT 'Which account manager covers which client';

MERGE INTO curated_prod.governance.account_manager_clients AS existing  -- example assignment
USING (VALUES ('am.west@transittech.example', 'HHS'), ('am.west@transittech.example', 'RVU'),
              ('am.central@transittech.example', 'CCT'))
  AS wanted (principal, client_code)
ON existing.principal = wanted.principal AND existing.client_code = wanted.client_code
WHEN NOT MATCHED THEN INSERT (principal, client_code) VALUES (wanted.principal, wanted.client_code);

-- ------------------------------------------------------------ row filter ----
-- Internal Ops, Finance and the pipeline see every client. A client's ops
-- group sees only its client (client_reader_groups). An account manager sees
-- assigned clients (account_manager_clients). Evaluated per reader, so one table
-- safely serves all clients, and a new client is a row, not a change here.
-- The mapping tables are read with the function owner's rights; current_user() and
-- is_account_group_member() still check the reader (nested groups count).
-- The parameter is named row_client_code, not client_code: inside the subqueries a bare
-- client_code would resolve to the mapping table's own column, the comparison would
-- always be true, and every reader would see every client.
CREATE OR REPLACE FUNCTION curated_prod.governance.client_row_filter(row_client_code STRING)
RETURNS BOOLEAN
COMMENT 'Client isolation for every client-level table'
RETURN
  is_account_group_member('tt_pipeline')
  OR is_account_group_member('tt_ops')
  OR is_account_group_member('tt_finance')
  OR EXISTS (
        SELECT 1 FROM curated_prod.governance.client_reader_groups g
        WHERE g.client_code = row_client_code AND is_account_group_member(g.group_name))
  OR (is_account_group_member('tt_account_mgmt') AND EXISTS (
        SELECT 1 FROM curated_prod.governance.account_manager_clients a
        WHERE a.client_code = row_client_code AND a.principal = current_user()));

ALTER TABLE curated_prod.operations.ops_route_stop_hour   SET ROW FILTER curated_prod.governance.client_row_filter ON (client_code);
ALTER TABLE curated_prod.operations.route_day_capacity    SET ROW FILTER curated_prod.governance.client_row_filter ON (client_code);
ALTER TABLE curated_prod.finance.billing_monthly_current  SET ROW FILTER curated_prod.governance.client_row_filter ON (client_code);
ALTER TABLE curated_prod.finance.billing_monthly_closed   SET ROW FILTER curated_prod.governance.client_row_filter ON (client_code);
ALTER TABLE curated_prod.finance.billing_adjustments      SET ROW FILTER curated_prod.governance.client_row_filter ON (client_code);
ALTER TABLE cleansed_prod.badge_taps.badge_tap            SET ROW FILTER curated_prod.governance.client_row_filter ON (client_code);

-- ---------------------------------------------------------- column masks ----
-- Rider identifiers are hidden unless the reader is privacy-approved.
-- Even approved readers only reach these schemas through an explicit grant.
CREATE OR REPLACE FUNCTION curated_prod.governance.mask_email(email STRING)
RETURNS STRING
RETURN CASE WHEN is_account_group_member('tt_privacy_approved') THEN email
            ELSE concat('***@', substring_index(email, '@', -1)) END;

CREATE OR REPLACE FUNCTION curated_prod.governance.mask_badge(badge_id STRING)
RETURNS STRING
RETURN CASE WHEN is_account_group_member('tt_privacy_approved') THEN badge_id
            ELSE sha2(concat('tt-rider-v1:', badge_id), 256) END;   -- stable pseudonym for counting only

ALTER TABLE cleansed_prod.badge_taps.badge_tap ALTER COLUMN rider_email SET MASK curated_prod.governance.mask_email;
ALTER TABLE cleansed_prod.badge_taps.badge_tap ALTER COLUMN badge_id    SET MASK curated_prod.governance.mask_badge;
-- The raw catalog keeps files and rows as delivered; nobody but the pipeline and
-- data engineering can read it (no other grants below), and never raw_prod.badge_taps.

-- ---------------------------------------------------------------- grants ----
-- Pipeline: only what it needs. It creates and writes tables in its schemas, reads and writes
-- the landing volume, and cannot create catalogs, schemas or volumes, or grant anything.
GRANT USE CATALOG ON CATALOG raw_prod      TO `tt_pipeline`;
GRANT USE CATALOG ON CATALOG cleansed_prod TO `tt_pipeline`;
GRANT USE CATALOG ON CATALOG curated_prod  TO `tt_pipeline`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA raw_prod.shuttleops       TO `tt_pipeline`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA raw_prod.ridelink         TO `tt_pipeline`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA raw_prod.reference        TO `tt_pipeline`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA raw_prod.badge_taps       TO `tt_pipeline`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA cleansed_prod.ridership   TO `tt_pipeline`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA cleansed_prod.reference   TO `tt_pipeline`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA cleansed_prod.badge_taps  TO `tt_pipeline`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA curated_prod.operations   TO `tt_pipeline`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA curated_prod.finance      TO `tt_pipeline`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA curated_prod.audit        TO `tt_pipeline`;
GRANT USE SCHEMA ON SCHEMA raw_prod.landing TO `tt_pipeline`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME raw_prod.landing.files TO `tt_pipeline`;

-- Readers of curated tables need USE CATALOG on curated_prod only.
GRANT USE CATALOG ON CATALOG curated_prod
  TO `tt_ops`, `tt_finance`, `tt_account_mgmt`, `tt_data_engineering`, `client_ops`;

-- Operations (internal) and client ops leads: operational tables only.
GRANT USE SCHEMA, SELECT ON SCHEMA curated_prod.operations
  TO `tt_ops`, `client_ops`;

-- Finance: billing tables, plus operations for context. Nothing rider-level.
GRANT USE SCHEMA, SELECT ON SCHEMA curated_prod.finance    TO `tt_finance`;
GRANT USE SCHEMA, SELECT ON SCHEMA curated_prod.operations TO `tt_finance`;

-- Account Management (and the Genie space they use): one curated table only.
GRANT USE SCHEMA ON SCHEMA curated_prod.operations TO `tt_account_mgmt`;
GRANT SELECT ON TABLE curated_prod.operations.route_day_capacity TO `tt_account_mgmt`;

-- Data engineering: read prod for support; write only in dev. Not the badge tap schemas.
GRANT USE CATALOG ON CATALOG raw_prod      TO `tt_data_engineering`;
GRANT USE CATALOG ON CATALOG cleansed_prod TO `tt_data_engineering`;
GRANT USE SCHEMA, SELECT ON SCHEMA raw_prod.shuttleops        TO `tt_data_engineering`;
GRANT USE SCHEMA, SELECT ON SCHEMA raw_prod.ridelink          TO `tt_data_engineering`;
GRANT USE SCHEMA, SELECT ON SCHEMA raw_prod.reference         TO `tt_data_engineering`;
GRANT USE SCHEMA, SELECT ON SCHEMA cleansed_prod.ridership    TO `tt_data_engineering`;
GRANT USE SCHEMA, SELECT ON SCHEMA cleansed_prod.reference    TO `tt_data_engineering`;
GRANT USE SCHEMA, SELECT ON SCHEMA curated_prod.operations    TO `tt_data_engineering`;
GRANT USE SCHEMA, SELECT ON SCHEMA curated_prod.audit         TO `tt_data_engineering`;

-- Rider data: no standing grant. Access is granted per approved request:
--   GRANT USE CATALOG ON CATALOG cleansed_prod TO `tt_privacy_approved`;
--   GRANT USE SCHEMA, SELECT ON SCHEMA cleansed_prod.badge_taps TO `tt_privacy_approved`;
-- Riverton's frequent-rider list is not produced in v1 (see decision log #9).

-- The filter function and its mapping table run with the definer's rights for
-- the table read, but callers need EXECUTE on the function.
-- Readers get no SELECT on the mapping tables: they cannot see who reads which client.
GRANT USE SCHEMA ON SCHEMA curated_prod.governance
  TO `tt_ops`, `tt_finance`, `tt_account_mgmt`, `client_ops`;
GRANT EXECUTE ON FUNCTION curated_prod.governance.client_row_filter
  TO `tt_ops`, `tt_finance`, `tt_account_mgmt`, `client_ops`;

-- --------------------------------------------------------------- Genie ----
-- The Genie space for account managers is configured with exactly one table:
--   curated_prod.operations.route_day_capacity
-- Genie runs each question with the asking user's own permissions, so the row
-- filter above limits each account manager to their assigned clients. It has
-- no access to the raw or cleansed catalogs, finance or badge taps.
--
-- Dashboards: publish with "individual data permissions" (each viewer's own
-- credentials). Publishing with the owner's embedded credentials would bypass
-- the row filter and expose every client to every viewer.

-- ---------------------------------------------- verification (run as each) --
-- As a member of client_hhs_ops: must return only HHS.
--   SELECT DISTINCT client_code FROM curated_prod.operations.ops_route_stop_hour;
-- As a member of client_hhs_ops: must fail (no grant on the mapping table).
--   SELECT * FROM curated_prod.governance.client_reader_groups;
-- After onboarding a test client (a group in client_ops plus its client_reader_groups row),
-- a member of that group must see only that client, with no change to this file.
-- As am.central@transittech.example: must return only CCT, and fail on finance tables.
--   SELECT DISTINCT client_code FROM curated_prod.operations.route_day_capacity;
-- As am.west@transittech.example: must return HHS and RVU, not CCT.
--   SELECT DISTINCT client_code FROM curated_prod.operations.route_day_capacity;
-- As am.central@transittech.example:
--   SELECT * FROM curated_prod.finance.billing_monthly_current;   -- permission denied
-- As anyone not privacy-approved: emails show as ***@riverton.edu.
--   SELECT rider_email FROM cleansed_prod.badge_taps.badge_tap LIMIT 5;
