CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS clean;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Raw landing tables
CREATE TABLE IF NOT EXISTS raw.workspaces (
    workspace_id TEXT,
    name TEXT,
    plan TEXT,
    byok TEXT,
    created_at TEXT
);

CREATE TABLE IF NOT EXISTS raw.workspace_plan_history (
    workspace_id TEXT,
    plan TEXT,
    effective_from TEXT
);

CREATE TABLE IF NOT EXISTS raw.users (
    user_id TEXT,
    workspace_id TEXT,
    email TEXT,
    created_at TEXT
);

CREATE TABLE IF NOT EXISTS raw.plans (
    plan TEXT,
    usd_per_credit TEXT
);

CREATE TABLE IF NOT EXISTS raw.provider_quotas (
    provider TEXT,
    month TEXT,
    monthly_quota_calls TEXT
);

CREATE TABLE IF NOT EXISTS raw.enrich_runs (
    run_id TEXT,
    workspace_id TEXT,
    user_id TEXT,
    source TEXT,
    created_at TEXT,
    started_at TEXT,
    finished_at TEXT,
    heartbeat_at TEXT,
    status TEXT,
    attempt TEXT,
    requeue_count TEXT,
    row_count TEXT,
    request_json TEXT,
    fingerprint TEXT
);

CREATE TABLE IF NOT EXISTS raw.credit_ledger (
    entry_id TEXT,
    workspace_id TEXT,
    run_id TEXT,
    at TEXT,
    kind TEXT,
    credits TEXT
);

CREATE TABLE IF NOT EXISTS raw.product_events (
    event_id TEXT,
    workspace_id TEXT,
    user_id TEXT,
    event TEXT,
    at TEXT
);

-- Q6 & Q7 raw CSV tables (marketing & billing)
CREATE TABLE IF NOT EXISTS raw.signup_attribution (
    workspace_id TEXT,
    signup_at TEXT,
    first_utm_source TEXT,
    first_utm_medium TEXT,
    first_utm_campaign TEXT,
    first_referrer TEXT,
    last_utm_source TEXT,
    last_utm_medium TEXT,
    last_utm_campaign TEXT,
    landing_page TEXT
);

CREATE TABLE IF NOT EXISTS raw.ad_spend (
    date TEXT,
    platform TEXT,
    campaign TEXT,
    currency TEXT,
    spend TEXT,
    clicks TEXT
);

CREATE TABLE IF NOT EXISTS raw.subscriptions (
    subscription_id TEXT,
    workspace_id TEXT,
    plan TEXT,
    billing_period TEXT,
    price_usd TEXT,
    started_at TEXT,
    ended_at TEXT,
    end_reason TEXT
);

CREATE TABLE IF NOT EXISTS raw.invoices (
    invoice_id TEXT,
    workspace_id TEXT,
    subscription_id TEXT,
    issued_at TEXT,
    period_start TEXT,
    period_end TEXT,
    amount TEXT,
    currency TEXT,
    status TEXT
);

-- Optional raw tables when subfolders from DATA.md are present
CREATE TABLE IF NOT EXISTS raw.provider_calls (
    payload JSONB,
    source_file TEXT
);

CREATE TABLE IF NOT EXISTS raw.vendor_people (
    payload JSONB
);

CREATE TABLE IF NOT EXISTS raw.crm_contacts (
    payload JSONB
);

CREATE TABLE IF NOT EXISTS raw.scraped_profiles (
    payload JSONB
);

-- Audit log for every cleaning/normalization rule applied
CREATE TABLE IF NOT EXISTS clean.cleaning_audit_log (
    audit_id SERIAL PRIMARY KEY,
    issue_code TEXT NOT NULL,
    table_name TEXT NOT NULL,
    rows_affected BIGINT NOT NULL,
    fix_summary TEXT NOT NULL,
    fix_location TEXT NOT NULL
);