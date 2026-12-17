-- Q1: Enrichment speed & reliability
CREATE OR REPLACE VIEW analytics.vw_q1_enrichment_speed AS
SELECT
    DATE_TRUNC('day', created_at)::DATE AS run_date,
    source,
    status,
    COUNT(*) AS total_runs,
    COUNT(*) FILTER (WHERE finished_at IS NULL) AS unfinished_runs,
    COUNT(*) FILTER (WHERE requeue_count > 0) AS requeued_runs,
    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY run_duration_sec) AS p50_duration_sec,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY run_duration_sec) AS p95_duration_sec,
    AVG(run_duration_sec) AS avg_duration_sec
FROM clean.enrich_runs
GROUP BY 1, 2, 3;

-- Q2: Provider quota usage & monthly runway (non-BYOK, HTTP 200, 15-min free repeat rule)
CREATE OR REPLACE VIEW analytics.vw_q2_provider_quota AS
WITH calls_expanded AS (
    SELECT
        COALESCE(payload->>'provider', payload->>'provider_name', 'unknown') AS provider,
        COALESCE(payload->>'workspace_id', '') AS workspace_id,
        COALESCE((payload->>'status_code')::INT, (payload->>'http_status')::INT, 200) AS http_status,
        TO_CHAR(
            COALESCE(
                NULLIF(payload->>'called_at', '')::TIMESTAMPTZ,
                NULLIF(payload->>'at', '')::TIMESTAMPTZ,
                NULLIF(payload->>'timestamp', '')::TIMESTAMPTZ
            ),
            'YYYY-MM'
        ) AS month,
        COALESCE(
            NULLIF(payload->>'called_at', '')::TIMESTAMPTZ,
            NULLIF(payload->>'at', '')::TIMESTAMPTZ,
            NULLIF(payload->>'timestamp', '')::TIMESTAMPTZ
        ) AS called_at,
        COALESCE(payload->>'request_key', payload->>'fingerprint', payload->>'id', payload::TEXT) AS req_key
    FROM raw.provider_calls
),
non_byok_200 AS (
    SELECT
        c.provider,
        c.workspace_id,
        c.month,
        c.called_at,
        c.req_key,
        LAG(c.called_at) OVER (
            PARTITION BY c.workspace_id, c.provider, c.req_key
            ORDER BY c.called_at
        ) AS prev_called_at
    FROM calls_expanded c
    LEFT JOIN clean.workspaces w
      ON c.workspace_id = w.workspace_id
    WHERE c.http_status = 200
      AND c.month IS NOT NULL
      AND COALESCE(w.byok, FALSE) = FALSE
),
billable_calls AS (
    SELECT
        *,
        CASE
            WHEN prev_called_at IS NOT NULL
             AND EXTRACT(EPOCH FROM (called_at - prev_called_at)) <= 900
            THEN TRUE
            ELSE FALSE
        END AS is_free_repeat
    FROM non_byok_200
)
SELECT
    q.provider,
    q.month,
    q.monthly_quota_calls,
    COUNT(b.called_at) FILTER (WHERE NOT b.is_free_repeat) AS billable_http200_calls,
    COUNT(b.called_at) FILTER (WHERE b.is_free_repeat) AS free_repeat_calls,
    ROUND(
        100.0 * COUNT(b.called_at) FILTER (WHERE NOT b.is_free_repeat) / NULLIF(q.monthly_quota_calls, 0),
        2
    ) AS quota_pct_used,
    CASE
        WHEN COUNT(b.called_at) FILTER (WHERE NOT b.is_free_repeat) = 0 THEN NULL
        ELSE ROUND(
            (q.monthly_quota_calls::NUMERIC / NULLIF(COUNT(b.called_at) FILTER (WHERE NOT b.is_free_repeat), 0)) * 30.0,
            1
        )
    END AS est_runway_days_at_month_pace
FROM clean.provider_quotas q
LEFT JOIN billable_calls b
  ON q.provider = b.provider
 AND q.month = b.month
GROUP BY 1, 2, 3;

-- Q3: Workspace credit & unit economics baseline
CREATE OR REPLACE VIEW analytics.vw_q3_workspace_economics AS
WITH ledger_agg AS (
    SELECT
        workspace_id,
        SUM(credits) FILTER (WHERE kind = 'reserve') AS reserved_credits,
        SUM(credits) FILTER (WHERE kind = 'charge') AS charged_credits,
        SUM(credits) FILTER (WHERE kind = 'release') AS released_credits,
        SUM(credits) FILTER (WHERE kind = 'refund') AS refunded_credits
    FROM clean.credit_ledger
    GROUP BY 1
)
SELECT
    w.workspace_id,
    w.name,
    w.plan,
    w.byok,
    p.usd_per_credit,
    COALESCE(l.charged_credits, 0) - COALESCE(l.refunded_credits, 0) AS net_charged_credits,
    (COALESCE(l.charged_credits, 0) - COALESCE(l.refunded_credits, 0)) * COALESCE(p.usd_per_credit, 0) AS estimated_credit_revenue_usd
FROM clean.workspaces w
LEFT JOIN clean.plans p
  ON w.plan = p.plan
LEFT JOIN ledger_agg l
  ON w.workspace_id = l.workspace_id;

-- Q4: Growth metrics (workspaces, signups, runs, product events)
CREATE OR REPLACE VIEW analytics.vw_q4_growth_weekly AS
WITH signups AS (
    SELECT DATE_TRUNC('week', created_at)::DATE AS week_start, COUNT(*) AS new_workspaces
    FROM clean.workspaces GROUP BY 1
),
runs AS (
    SELECT DATE_TRUNC('week', created_at)::DATE AS week_start, COUNT(*) AS enrich_runs
    FROM clean.enrich_runs GROUP BY 1
),
events AS (
    SELECT DATE_TRUNC('week', at)::DATE AS week_start, COUNT(*) AS product_events
    FROM clean.product_events GROUP BY 1
)
SELECT
    COALESCE(s.week_start, r.week_start, e.week_start) AS week_start,
    COALESCE(s.new_workspaces, 0) AS new_workspaces,
    COALESCE(r.enrich_runs, 0) AS enrich_runs,
    COALESCE(e.product_events, 0) AS product_events
FROM signups s
FULL OUTER JOIN runs r ON s.week_start = r.week_start
FULL OUTER JOIN events e ON COALESCE(s.week_start, r.week_start) = e.week_start;

-- Q5: People deduplication mapping & merged table (populated by scripts/build_db.py when people sources exist)
CREATE TABLE IF NOT EXISTS analytics.person_source_map (
    source TEXT NOT NULL CHECK (source IN ('vendor', 'crm', 'scraped')),
    record_id TEXT NOT NULL,
    person_id TEXT NOT NULL,
    PRIMARY KEY (source, record_id)
);

CREATE TABLE IF NOT EXISTS analytics.dim_people (
    person_id TEXT PRIMARY KEY,
    sources_present TEXT[] NOT NULL,
    record_count INT NOT NULL,
    email TEXT,
    linkedin_url TEXT,
    phone TEXT,
    company TEXT
);

CREATE OR REPLACE VIEW analytics.vw_q5_people_dedup_summary AS
SELECT
    source,
    COUNT(*) AS mapped_records,
    COUNT(DISTINCT person_id) AS unique_people_represented
FROM analytics.person_source_map
GROUP BY source
ORDER BY mapped_records DESC;

CREATE OR REPLACE VIEW analytics.vw_q5_people_completeness AS
SELECT
    COUNT(*) AS total_unique_people,
    COUNT(*) FILTER (WHERE email IS NOT NULL AND TRIM(email) <> '') AS with_email,
    COUNT(*) FILTER (WHERE linkedin_url IS NOT NULL AND TRIM(linkedin_url) <> '') AS with_linkedin,
    COUNT(*) FILTER (WHERE phone IS NOT NULL AND TRIM(phone) <> '') AS with_phone,
    COUNT(*) FILTER (WHERE company IS NOT NULL AND TRIM(company) <> '') AS with_company,
    ROUND(100.0 * COUNT(*) FILTER (WHERE email IS NOT NULL AND TRIM(email) <> '') / NULLIF(COUNT(*), 0), 1) AS pct_email,
    ROUND(100.0 * COUNT(*) FILTER (WHERE linkedin_url IS NOT NULL AND TRIM(linkedin_url) <> '') / NULLIF(COUNT(*), 0), 1) AS pct_linkedin,
    ROUND(100.0 * COUNT(*) FILTER (WHERE phone IS NOT NULL AND TRIM(phone) <> '') / NULLIF(COUNT(*), 0), 1) AS pct_phone,
    ROUND(100.0 * COUNT(*) FILTER (WHERE company IS NOT NULL AND TRIM(company) <> '') / NULLIF(COUNT(*), 0), 1) AS pct_company
FROM analytics.dim_people;

-- Q6: Marketing channels - paid workspaces, paid revenue, USD-normalized ad spend & CAC
CREATE OR REPLACE VIEW analytics.vw_q6_marketing_channels AS
WITH normalized_spend AS (
    SELECT
        CASE LOWER(TRIM(platform))
            WHEN 'google_ads' THEN 'google'
            WHEN 'linkedin_ads' THEN 'linkedin'
            WHEN 'meta_ads' THEN 'meta'
            ELSE LOWER(TRIM(platform))
        END AS channel,
        CASE UPPER(TRIM(currency))
            WHEN 'AED' THEN NULLIF(TRIM(spend), '')::NUMERIC / 3.6725
            ELSE NULLIF(TRIM(spend), '')::NUMERIC
        END AS spend_usd_est,
        COALESCE(NULLIF(TRIM(clicks), '')::BIGINT, 0) AS clicks
    FROM raw.ad_spend
),
spend_by_channel AS (
    SELECT
        channel,
        COALESCE(SUM(spend_usd_est), 0)::NUMERIC(12, 2) AS ad_spend_usd_est,
        SUM(clicks) AS total_clicks
    FROM normalized_spend
    GROUP BY channel
),
paid_by_workspace AS (
    SELECT
        TRIM(workspace_id) AS workspace_id,
        SUM(COALESCE(NULLIF(TRIM(amount), '')::NUMERIC, 0)) AS paid_revenue_usd
    FROM raw.invoices
    WHERE LOWER(TRIM(status)) = 'paid'
    GROUP BY TRIM(workspace_id)
),
attributed_signups AS (
    SELECT
        TRIM(a.workspace_id) AS workspace_id,
        CASE LOWER(COALESCE(NULLIF(TRIM(a.first_utm_source), ''), 'unattributed / direct'))
            WHEN 'google' THEN 'google'
            WHEN 'adwords' THEN 'google'
            WHEN 'linkedin' THEN 'linkedin'
            WHEN 'lnkd' THEN 'linkedin'
            WHEN 'fb' THEN 'meta'
            WHEN 'facebook' THEN 'meta'
            WHEN 'meta' THEN 'meta'
            WHEN 'instagram' THEN 'meta'
            ELSE LOWER(COALESCE(NULLIF(TRIM(a.first_utm_source), ''), 'unattributed / direct'))
        END AS channel,
        COALESCE(p.paid_revenue_usd, 0)::NUMERIC(12, 2) AS paid_revenue_usd,
        (COALESCE(p.paid_revenue_usd, 0) > 0) AS is_paid_ws
    FROM raw.signup_attribution a
    LEFT JOIN paid_by_workspace p ON TRIM(a.workspace_id) = p.workspace_id
)
SELECT
    s.channel,
    COUNT(*) AS signups,
    COUNT(*) FILTER (WHERE s.is_paid_ws) AS paid_workspaces,
    SUM(s.paid_revenue_usd)::NUMERIC(12, 2) AS paid_revenue_usd,
    COALESCE(sp.ad_spend_usd_est, 0)::NUMERIC(12, 2) AS ad_spend_usd_est,
    COALESCE(sp.total_clicks, 0) AS total_clicks,
    CASE
        WHEN COUNT(*) FILTER (WHERE s.is_paid_ws) > 0
        THEN (COALESCE(sp.ad_spend_usd_est, 0) / COUNT(*) FILTER (WHERE s.is_paid_ws))::NUMERIC(12, 2)
        ELSE NULL
    END AS cac_per_paid_ws_usd
FROM attributed_signups s
LEFT JOIN spend_by_channel sp ON s.channel = sp.channel
GROUP BY s.channel, sp.ad_spend_usd_est, sp.total_clicks
ORDER BY paid_revenue_usd DESC;

-- Q7: Active MRR by plan (annual normalized / 12)
CREATE OR REPLACE VIEW analytics.vw_q7_active_mrr AS
SELECT
    LOWER(TRIM(plan)) AS plan,
    COUNT(*) AS active_subscriptions,
    SUM(
        CASE
            WHEN LOWER(TRIM(billing_period)) = 'annual'
                THEN COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0) / 12.0
            ELSE COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0)
        END
    )::NUMERIC(12, 2) AS mrr_usd
FROM raw.subscriptions
WHERE NULLIF(TRIM(ended_at), '') IS NULL
GROUP BY LOWER(TRIM(plan))
ORDER BY mrr_usd DESC;

-- Q7: Invoice status & leakage summary
CREATE OR REPLACE VIEW analytics.vw_q7_invoice_leakage AS
SELECT
    LOWER(TRIM(status)) AS status,
    COUNT(*) AS invoice_count,
    SUM(COALESCE(NULLIF(TRIM(amount), '')::NUMERIC, 0))::NUMERIC(12, 2) AS total_amount_usd
FROM raw.invoices
GROUP BY LOWER(TRIM(status))
ORDER BY total_amount_usd DESC;