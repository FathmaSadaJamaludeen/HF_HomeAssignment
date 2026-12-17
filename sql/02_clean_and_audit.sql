TRUNCATE TABLE clean.cleaning_audit_log RESTART IDENTITY;

-- 1. Plans
DROP TABLE IF EXISTS clean.plans CASCADE;
CREATE TABLE clean.plans AS
SELECT
    LOWER(TRIM(plan)) AS plan,
    usd_per_credit::NUMERIC(10, 4) AS usd_per_credit
FROM raw.plans
WHERE plan IS NOT NULL;

-- 2. Workspaces (normalize BYOK strings/nulls to boolean)
DROP TABLE IF EXISTS clean.workspaces CASCADE;
CREATE TABLE clean.workspaces AS
SELECT
    TRIM(workspace_id) AS workspace_id,
    TRIM(name) AS name,
    LOWER(TRIM(plan)) AS plan,
    CASE
        WHEN LOWER(TRIM(COALESCE(byok, ''))) IN ('true', '1', 'yes') THEN TRUE
        ELSE FALSE
    END AS byok,
    (byok IS NULL OR TRIM(byok) = '') AS byok_was_null,
    created_at::TIMESTAMPTZ AS created_at
FROM raw.workspaces;

INSERT INTO clean.cleaning_audit_log (issue_code, table_name, rows_affected, fix_summary, fix_location)
SELECT
    'NON_STANDARD_BYOK_ENCODING',
    'clean.workspaces',
    COUNT(*),
    'Normalized mixed boolean/integer/text/null BYOK values to strict BOOLEAN (nulls defaulted to FALSE and flagged in byok_was_null)',
    'sql/02_clean_and_audit.sql'
FROM raw.workspaces
WHERE LOWER(TRIM(COALESCE(byok, ''))) NOT IN ('true', 'false');

-- 3. Workspace plan history (parse mixed ISO/space timestamps, clamp pre-creation sub-second timestamps)
DROP TABLE IF EXISTS clean.workspace_plan_history CASCADE;
CREATE TABLE clean.workspace_plan_history AS
SELECT
    TRIM(h.workspace_id) AS workspace_id,
    LOWER(TRIM(h.plan)) AS plan,
    h.effective_from::TIMESTAMPTZ AS raw_effective_from,
    GREATEST(h.effective_from::TIMESTAMPTZ, w.created_at) AS effective_from,
    (h.effective_from::TIMESTAMPTZ < w.created_at) AS clamped_to_workspace_created_at,
    LEAD(GREATEST(h.effective_from::TIMESTAMPTZ, w.created_at)) OVER (
        PARTITION BY TRIM(h.workspace_id)
        ORDER BY GREATEST(h.effective_from::TIMESTAMPTZ, w.created_at)
    ) AS effective_to
FROM raw.workspace_plan_history h
JOIN clean.workspaces w
  ON TRIM(h.workspace_id) = w.workspace_id;

INSERT INTO clean.cleaning_audit_log (issue_code, table_name, rows_affected, fix_summary, fix_location)
SELECT
    'PLAN_HISTORY_BEFORE_WORKSPACE_CREATED',
    'clean.workspace_plan_history',
    COUNT(*),
    'Clamped effective_from to workspaces.created_at where sub-second timestamp truncation placed effective_from slightly earlier',
    'sql/02_clean_and_audit.sql'
FROM clean.workspace_plan_history
WHERE clamped_to_workspace_created_at;

-- 4. Users
DROP TABLE IF EXISTS clean.users CASCADE;
CREATE TABLE clean.users AS
SELECT
    TRIM(user_id) AS user_id,
    TRIM(workspace_id) AS workspace_id,
    LOWER(TRIM(email)) AS email,
    created_at::TIMESTAMPTZ AS created_at
FROM raw.users;

-- 5. Provider quotas
DROP TABLE IF EXISTS clean.provider_quotas CASCADE;
CREATE TABLE clean.provider_quotas AS
SELECT
    LOWER(TRIM(provider)) AS provider,
    TRIM(month) AS month,
    monthly_quota_calls::BIGINT AS monthly_quota_calls
FROM raw.provider_quotas;

-- 6. Enrich runs (lowercase status/source, cast JSONB & numeric counters, compute duration)
DROP TABLE IF EXISTS clean.enrich_runs CASCADE;
CREATE TABLE clean.enrich_runs AS
SELECT
    TRIM(run_id) AS run_id,
    TRIM(workspace_id) AS workspace_id,
    TRIM(user_id) AS user_id,
    LOWER(TRIM(source)) AS source,
    created_at::TIMESTAMPTZ AS created_at,
    NULLIF(TRIM(started_at), '')::TIMESTAMPTZ AS started_at,
    NULLIF(TRIM(finished_at), '')::TIMESTAMPTZ AS finished_at,
    NULLIF(TRIM(heartbeat_at), '')::TIMESTAMPTZ AS heartbeat_at,
    LOWER(TRIM(status)) AS status,
    attempt::INT AS attempt,
    requeue_count::INT AS requeue_count,
    row_count::INT AS row_count,
    request_json::JSONB AS request_json,
    TRIM(fingerprint) AS fingerprint,
    CASE
        WHEN NULLIF(TRIM(finished_at), '') IS NOT NULL AND NULLIF(TRIM(started_at), '') IS NOT NULL
        THEN EXTRACT(EPOCH FROM (finished_at::TIMESTAMPTZ - started_at::TIMESTAMPTZ))
    END AS run_duration_sec
FROM raw.enrich_runs;

INSERT INTO clean.cleaning_audit_log (issue_code, table_name, rows_affected, fix_summary, fix_location)
SELECT
    'UPPERCASE_OR_UNTRIMMED_RUN_STATUS',
    'clean.enrich_runs',
    COUNT(*),
    'Standardized enrich_runs.status to lowercase trimmed text (e.g. SUCCEEDED -> succeeded)',
    'sql/02_clean_and_audit.sql'
FROM raw.enrich_runs
WHERE status <> LOWER(TRIM(status));

INSERT INTO clean.cleaning_audit_log (issue_code, table_name, rows_affected, fix_summary, fix_location)
SELECT
    'UNFINISHED_RUN_NULL_FINISHED_AT',
    'clean.enrich_runs',
    COUNT(*),
    'Preserved NULL finished_at for unfinished/stalled runs without fabricating timestamps',
    'sql/02_clean_and_audit.sql'
FROM clean.enrich_runs
WHERE finished_at IS NULL;

-- 7. Credit ledger
DROP TABLE IF EXISTS clean.credit_ledger CASCADE;
CREATE TABLE clean.credit_ledger AS
SELECT
    TRIM(entry_id) AS entry_id,
    TRIM(workspace_id) AS workspace_id,
    TRIM(run_id) AS run_id,
    at::TIMESTAMPTZ AS at,
    LOWER(TRIM(kind)) AS kind,
    credits::NUMERIC(14, 2) AS credits
FROM raw.credit_ledger;

-- 8. Product events (all normalized to UTC TIMESTAMPTZ)
DROP TABLE IF EXISTS clean.product_events CASCADE;
CREATE TABLE clean.product_events AS
SELECT
    TRIM(event_id) AS event_id,
    TRIM(workspace_id) AS workspace_id,
    TRIM(user_id) AS user_id,
    LOWER(TRIM(event)) AS event,
    at::TIMESTAMPTZ AS at
FROM raw.product_events;