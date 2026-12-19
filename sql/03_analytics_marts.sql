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

-- Q6: Marketing channels — full attribution/funnel/CAC/ROAS/retention view.
--   NOTE: column layout changed from the original view, so we DROP + CREATE.
DROP VIEW IF EXISTS analytics.vw_q6_marketing_channels CASCADE;

CREATE VIEW analytics.vw_q6_marketing_channels AS
WITH
valid_workspaces AS (
    SELECT workspace_id, name, plan, created_at
    FROM clean.workspaces
    WHERE NOT (
        LOWER(COALESCE(name, '')) LIKE '%test%'
        OR LOWER(COALESCE(name, '')) LIKE '%demo%'
        OR LOWER(COALESCE(name, '')) LIKE '%internal%'
        OR LOWER(COALESCE(name, '')) LIKE 'zz_%'
    )
),
spend_norm AS (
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
        END AS spend_usd,
        COALESCE(NULLIF(TRIM(clicks), '')::BIGINT, 0) AS clicks
    FROM raw.ad_spend
),
spend_agg AS (
    SELECT
        channel,
        COALESCE(SUM(spend_usd), 0)::NUMERIC(12, 2) AS ad_spend_usd,
        COALESCE(SUM(clicks), 0) AS clicks
    FROM spend_norm
    GROUP BY channel
),
paid_cash AS (
    SELECT TRIM(workspace_id) AS workspace_id,
           COALESCE(SUM(NULLIF(TRIM(amount), '')::NUMERIC), 0)::NUMERIC(12, 2) AS cash_paid_usd
    FROM raw.invoices
    WHERE LOWER(TRIM(status)) = 'paid'
    GROUP BY 1
),
refunds AS (
    SELECT TRIM(workspace_id) AS workspace_id,
           COALESCE(SUM(NULLIF(TRIM(amount), '')::NUMERIC), 0)::NUMERIC(12, 2) AS refunds_usd
    FROM raw.invoices
    WHERE LOWER(TRIM(status)) = 'refunded'
    GROUP BY 1
),
active_mrr AS (
    SELECT TRIM(workspace_id) AS workspace_id,
           COALESCE(SUM(
               CASE WHEN LOWER(TRIM(billing_period)) = 'annual'
                    THEN COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0) / 12.0
                    ELSE COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0)
               END
           ), 0)::NUMERIC(12, 2) AS active_mrr_usd
    FROM raw.subscriptions
    WHERE NULLIF(TRIM(ended_at), '') IS NULL
    GROUP BY 1
),
ever_paid AS (
    SELECT DISTINCT TRIM(workspace_id) AS workspace_id
    FROM raw.invoices
    WHERE LOWER(TRIM(status)) = 'paid'
),
workspace_metrics AS (
    SELECT
        w.workspace_id,
        w.plan,
        w.created_at,
        COALESCE(pc.cash_paid_usd, 0)::NUMERIC(12, 2) AS cash_paid_usd,
        COALESCE(rf.refunds_usd, 0)::NUMERIC(12, 2) AS refunds_usd,
        (COALESCE(pc.cash_paid_usd, 0) - COALESCE(rf.refunds_usd, 0))::NUMERIC(12, 2) AS net_cash_usd,
        COALESCE(am.active_mrr_usd, 0)::NUMERIC(12, 2) AS active_mrr_usd,
        (ep.workspace_id IS NOT NULL) AS is_ever_paid,
        (ep.workspace_id IS NOT NULL AND COALESCE(am.active_mrr_usd, 0) > 0) AS is_active_paid
    FROM valid_workspaces w
    LEFT JOIN paid_cash pc ON w.workspace_id = pc.workspace_id
    LEFT JOIN refunds rf ON w.workspace_id = rf.workspace_id
    LEFT JOIN active_mrr am ON w.workspace_id = am.workspace_id
    LEFT JOIN ever_paid ep ON w.workspace_id = ep.workspace_id
),
attr_source AS (
    SELECT
        TRIM(a.workspace_id) AS workspace_id,
        NULLIF(TRIM(a.first_utm_source), '') AS first_utm_source,
        NULLIF(TRIM(a.last_utm_source), '') AS last_utm_source,
        NULLIF(TRIM(a.first_referrer), '') AS first_referrer
    FROM raw.signup_attribution a
),
channel_map AS (
    SELECT
        w.workspace_id,
        a.first_utm_source,
        a.last_utm_source,
        a.first_referrer
    FROM valid_workspaces w
    LEFT JOIN attr_source a ON w.workspace_id = a.workspace_id
),
attr_long AS (
    SELECT
        workspace_id,
        'first_touch' AS attribution_model,
        CASE
            WHEN first_utm_source IS NOT NULL THEN
                CASE LOWER(first_utm_source)
                    WHEN 'google' THEN 'google'
                    WHEN 'adwords' THEN 'google'
                    WHEN 'linkedin' THEN 'linkedin'
                    WHEN 'lnkd' THEN 'linkedin'
                    WHEN 'fb' THEN 'meta'
                    WHEN 'facebook' THEN 'meta'
                    WHEN 'meta' THEN 'meta'
                    WHEN 'instagram' THEN 'meta'
                    WHEN 'newsletter' THEN 'newsletter'
                    ELSE LOWER(first_utm_source)
                END
            WHEN LOWER(COALESCE(first_referrer, '')) = 'google.com' THEN 'google_organic'
            WHEN LOWER(COALESCE(first_referrer, '')) LIKE '%partner-blog%' THEN 'partner_blog'
            ELSE 'direct / unattributed'
        END AS channel
    FROM channel_map
    UNION ALL
    SELECT
        workspace_id,
        'last_touch' AS attribution_model,
        CASE
            WHEN last_utm_source IS NOT NULL THEN
                CASE LOWER(last_utm_source)
                    WHEN 'google' THEN 'google'
                    WHEN 'adwords' THEN 'google'
                    WHEN 'linkedin' THEN 'linkedin'
                    WHEN 'lnkd' THEN 'linkedin'
                    WHEN 'fb' THEN 'meta'
                    WHEN 'facebook' THEN 'meta'
                    WHEN 'meta' THEN 'meta'
                    WHEN 'instagram' THEN 'meta'
                    WHEN 'newsletter' THEN 'newsletter'
                    ELSE LOWER(last_utm_source)
                END
            WHEN LOWER(COALESCE(first_referrer, '')) = 'google.com' THEN 'google_organic'
            WHEN LOWER(COALESCE(first_referrer, '')) LIKE '%partner-blog%' THEN 'partner_blog'
            ELSE 'direct / unattributed'
        END AS channel
    FROM channel_map
),
enriched AS (
    SELECT
        al.attribution_model,
        al.channel,
        m.workspace_id,
        m.plan,
        m.cash_paid_usd,
        m.refunds_usd,
        m.net_cash_usd,
        m.active_mrr_usd,
        m.is_ever_paid,
        m.is_active_paid
    FROM attr_long al
    JOIN workspace_metrics m ON al.workspace_id = m.workspace_id
),
agg AS (
    SELECT
        attribution_model,
        channel,
        COUNT(*) AS signups,
        COUNT(*) FILTER (WHERE is_ever_paid) AS paid_workspaces,
        COUNT(*) FILTER (WHERE is_active_paid) AS active_paid_workspaces,
        COUNT(*) FILTER (WHERE is_ever_paid AND NOT is_active_paid) AS churned_paid_workspaces,
        COALESCE(SUM(cash_paid_usd), 0)::NUMERIC(12, 2) AS cash_paid_usd,
        COALESCE(SUM(refunds_usd), 0)::NUMERIC(12, 2) AS refunds_usd,
        COALESCE(SUM(net_cash_usd), 0)::NUMERIC(12, 2) AS net_cash_usd,
        COALESCE(SUM(active_mrr_usd), 0)::NUMERIC(12, 2) AS active_mrr_usd
    FROM enriched
    GROUP BY 1, 2
)
SELECT
    a.attribution_model,
    a.channel,
    a.signups,
    a.paid_workspaces,
    a.active_paid_workspaces,
    a.churned_paid_workspaces,
    CASE WHEN a.signups > 0
         THEN ROUND(100.0 * a.paid_workspaces / a.signups, 1) ELSE NULL END AS signup_to_paid_pct,
    CASE WHEN a.paid_workspaces > 0
         THEN ROUND(100.0 * a.churned_paid_workspaces / a.paid_workspaces, 1) ELSE NULL END AS paid_churn_pct,
    CASE WHEN a.paid_workspaces > 0
         THEN ROUND(100.0 * a.active_paid_workspaces / a.paid_workspaces, 1) ELSE NULL END AS paid_retention_pct,
    a.cash_paid_usd,
    a.refunds_usd,
    a.net_cash_usd,
    a.active_mrr_usd,
    CASE WHEN a.active_paid_workspaces > 0
         THEN ROUND(a.active_mrr_usd / a.active_paid_workspaces, 2) ELSE NULL END AS avg_mrr_per_active_paid_ws_usd,
    COALESCE(sp.ad_spend_usd, 0)::NUMERIC(12, 2) AS ad_spend_usd,
    COALESCE(sp.clicks, 0) AS clicks,
    CASE WHEN COALESCE(sp.clicks, 0) > 0
         THEN ROUND(COALESCE(sp.ad_spend_usd, 0) / sp.clicks, 2) ELSE NULL END AS cpc_usd,
    CASE WHEN a.signups > 0
         THEN ROUND(COALESCE(sp.ad_spend_usd, 0) / a.signups, 2) ELSE NULL END AS cost_per_signup_usd,
    CASE WHEN a.paid_workspaces > 0
         THEN ROUND(COALESCE(sp.ad_spend_usd, 0) / a.paid_workspaces, 2) ELSE NULL END AS cac_usd,
    CASE WHEN COALESCE(sp.ad_spend_usd, 0) > 0
         THEN ROUND(a.net_cash_usd / sp.ad_spend_usd, 2) ELSE NULL END AS roas_cash,
    CASE WHEN COALESCE(sp.ad_spend_usd, 0) > 0
         THEN ROUND((a.active_mrr_usd * 12.0) / sp.ad_spend_usd, 2) ELSE NULL END AS roas_arr,
    CASE WHEN a.paid_workspaces > 0
          AND a.active_paid_workspaces > 0
          AND a.active_mrr_usd > 0
          AND COALESCE(sp.ad_spend_usd, 0) > 0
         THEN ROUND(
             (COALESCE(sp.ad_spend_usd, 0) / a.paid_workspaces)
             / (a.active_mrr_usd / a.active_paid_workspaces),
             1
         )
         ELSE NULL
    END AS payback_months
FROM agg a
LEFT JOIN spend_agg sp ON a.channel = sp.channel
ORDER BY a.attribution_model, a.active_mrr_usd DESC;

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

-- Q7: Invoice status & leakage summary — UPDATED with leakage_bucket
--   real_leakage  = failed + refunded (actually lost / at-risk money)
--   billing_noise = void (duplicate / invalid invoices — NOT real loss)
--   collected     = paid
--   NOTE: adding a new column requires DROP + CREATE.
DROP VIEW IF EXISTS analytics.vw_q7_invoice_leakage CASCADE;

CREATE VIEW analytics.vw_q7_invoice_leakage AS
SELECT
    LOWER(TRIM(status)) AS status,
    CASE
        WHEN LOWER(TRIM(status)) IN ('failed', 'refunded') THEN 'real_leakage'
        WHEN LOWER(TRIM(status)) = 'void' THEN 'billing_noise'
        WHEN LOWER(TRIM(status)) = 'paid' THEN 'collected'
        ELSE 'other'
    END AS leakage_bucket,
    COUNT(*) AS invoice_count,
    SUM(COALESCE(NULLIF(TRIM(amount), '')::NUMERIC, 0))::NUMERIC(12, 2) AS total_amount_usd
FROM raw.invoices
GROUP BY LOWER(TRIM(status))
ORDER BY total_amount_usd DESC;

-- Q7: MRR concentration risk — top customers, plan mix, % of total MRR
DROP VIEW IF EXISTS analytics.vw_q7_mrr_concentration CASCADE;

CREATE VIEW analytics.vw_q7_mrr_concentration AS
WITH active_subs AS (
    SELECT
        TRIM(workspace_id) AS workspace_id,
        LOWER(TRIM(plan)) AS plan,
        CASE WHEN LOWER(TRIM(billing_period)) = 'annual'
             THEN COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0) / 12.0
             ELSE COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0)
        END AS mrr
    FROM raw.subscriptions
    WHERE NULLIF(TRIM(ended_at), '') IS NULL
),
ws_mrr AS (
    SELECT workspace_id, plan, SUM(mrr) AS mrr
    FROM active_subs
    GROUP BY 1, 2
),
ranked AS (
    SELECT
        workspace_id,
        plan,
        mrr,
        SUM(mrr) OVER () AS total_mrr,
        ROW_NUMBER() OVER (ORDER BY mrr DESC, workspace_id) AS rn,
        100.0 * mrr / NULLIF(SUM(mrr) OVER (), 0) AS pct_of_total
    FROM ws_mrr
)
SELECT
    workspace_id,
    plan,
    mrr::NUMERIC(12, 2) AS mrr,
    rn AS customer_rank,
    total_mrr::NUMERIC(12, 2) AS total_mrr,
    ROUND(pct_of_total::NUMERIC, 2) AS pct_of_total,
    CASE WHEN rn <= 5 THEN 'top_5'
         WHEN rn <= 10 THEN 'top_10'
         WHEN rn <= 20 THEN 'top_20'
         ELSE 'tail'
    END AS cohort
FROM ranked
ORDER BY rn;

-- Q7: Failed invoice watchlist (dunning) — who needs chasing before they churn
DROP VIEW IF EXISTS analytics.vw_q7_failed_invoice_watchlist CASCADE;

CREATE VIEW analytics.vw_q7_failed_invoice_watchlist AS
WITH failed_invoices AS (
    SELECT
        TRIM(workspace_id) AS workspace_id,
        COUNT(*) AS failed_invoice_count,
        SUM(COALESCE(NULLIF(TRIM(amount), '')::NUMERIC, 0)) AS total_failed_usd,
        MIN(NULLIF(TRIM(issued_at), '')::TIMESTAMPTZ) AS first_failed_at,
        MAX(NULLIF(TRIM(issued_at), '')::TIMESTAMPTZ) AS last_failed_at
    FROM raw.invoices
    WHERE LOWER(TRIM(status)) = 'failed'
    GROUP BY 1
),
active_sub AS (
    SELECT
        TRIM(workspace_id) AS workspace_id,
        BOOL_OR(NULLIF(TRIM(ended_at), '') IS NULL) AS has_active_sub,
        MAX(CASE WHEN NULLIF(TRIM(ended_at), '') IS NULL
                 THEN CASE WHEN LOWER(TRIM(billing_period)) = 'annual'
                          THEN COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0) / 12.0
                          ELSE COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0)
                     END
            END) AS active_mrr
    FROM raw.subscriptions
    GROUP BY 1
),
paid_after_failure AS (
    SELECT
        TRIM(workspace_id) AS workspace_id,
        MAX(NULLIF(TRIM(issued_at), '')::TIMESTAMPTZ) AS last_paid_at
    FROM raw.invoices
    WHERE LOWER(TRIM(status)) = 'paid'
    GROUP BY 1
)
SELECT
    f.workspace_id,
    f.failed_invoice_count,
    f.total_failed_usd::NUMERIC(12, 2) AS total_failed_usd,
    f.first_failed_at,
    f.last_failed_at,
    EXTRACT(EPOCH FROM (NOW() - f.first_failed_at)) / 86400.0 AS days_since_first_failure,
    COALESCE(a.has_active_sub, FALSE) AS has_active_sub,
    COALESCE(a.active_mrr, 0)::NUMERIC(12, 2) AS active_mrr,
    p.last_paid_at,
    CASE
        WHEN NOT COALESCE(a.has_active_sub, FALSE) THEN 'already_churned'
        WHEN p.last_paid_at IS NOT NULL AND p.last_paid_at > f.first_failed_at THEN 'recovered_then_risk'
        ELSE 'dunning_active'
    END AS dunning_status,
    CASE
        WHEN NOT COALESCE(a.has_active_sub, FALSE) THEN 'no_action (churned)'
        WHEN p.last_paid_at IS NOT NULL AND p.last_paid_at > f.first_failed_at THEN 'monitor'
        WHEN f.failed_invoice_count >= 2 THEN 'URGENT - contact customer'
        ELSE 'retry payment'
    END AS recommended_action
FROM failed_invoices f
LEFT JOIN active_sub a ON f.workspace_id = a.workspace_id
LEFT JOIN paid_after_failure p ON f.workspace_id = p.workspace_id
ORDER BY total_failed_usd DESC;

-- Q7: Churn analysis by plan and month
DROP VIEW IF EXISTS analytics.vw_q7_churn_analysis CASCADE;

CREATE VIEW analytics.vw_q7_churn_analysis AS
WITH subs AS (
    SELECT
        subscription_id,
        TRIM(workspace_id) AS workspace_id,
        LOWER(TRIM(plan)) AS plan,
        LOWER(TRIM(billing_period)) AS billing_period,
        CASE WHEN LOWER(TRIM(billing_period)) = 'annual'
             THEN COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0) / 12.0
             ELSE COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0)
        END AS mrr,
        NULLIF(TRIM(started_at), '')::TIMESTAMPTZ AS started_at,
        NULLIF(TRIM(ended_at), '')::TIMESTAMPTZ AS ended_at,
        LOWER(TRIM(COALESCE(end_reason, ''))) AS end_reason
    FROM raw.subscriptions
),
churned AS (
    SELECT
        DATE_TRUNC('month', ended_at)::DATE AS churn_month,
        workspace_id,
        plan,
        mrr,
        end_reason
    FROM subs
    WHERE ended_at IS NOT NULL
      AND end_reason <> 'upgraded'
)
SELECT
    TO_CHAR(churn_month, 'YYYY-MM') AS churn_month,
    COUNT(*) AS churned_logos,
    SUM(mrr)::NUMERIC(12, 2) AS mrr_lost,
    COUNT(*) FILTER (WHERE plan = 'scale') AS scale_churned,
    COUNT(*) FILTER (WHERE plan = 'growth') AS growth_churned,
    COUNT(*) FILTER (WHERE plan = 'starter') AS starter_churned,
    SUM(mrr) FILTER (WHERE plan = 'scale')::NUMERIC(12, 2) AS scale_mrr_lost,
    SUM(mrr) FILTER (WHERE plan = 'growth')::NUMERIC(12, 2) AS growth_mrr_lost,
    SUM(mrr) FILTER (WHERE plan = 'starter')::NUMERIC(12, 2) AS starter_mrr_lost
FROM churned
GROUP BY 1
ORDER BY 1;

-- Q7: RevOps one-row scorecard (current MRR, concentration, leakage, churn)
DROP VIEW IF EXISTS analytics.vw_q7_revops_snapshot CASCADE;

CREATE VIEW analytics.vw_q7_revops_snapshot AS
WITH current_mrr AS (
    SELECT
        COALESCE(SUM(CASE WHEN LOWER(TRIM(billing_period)) = 'annual'
                          THEN COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0) / 12.0
                          ELSE COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0)
                     END), 0) AS total_mrr,
        COUNT(DISTINCT workspace_id) AS active_paid_logos,
        COUNT(DISTINCT workspace_id) FILTER (WHERE LOWER(TRIM(plan)) = 'scale') AS scale_logos
    FROM raw.subscriptions
    WHERE NULLIF(TRIM(ended_at), '') IS NULL
),
mrr_by_plan AS (
    SELECT
        LOWER(TRIM(plan)) AS plan,
        SUM(CASE WHEN LOWER(TRIM(billing_period)) = 'annual'
                 THEN COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0) / 12.0
                 ELSE COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0)
            END) AS mrr
    FROM raw.subscriptions
    WHERE NULLIF(TRIM(ended_at), '') IS NULL
    GROUP BY 1
),
top_scale_mrr AS (
    SELECT COALESCE(SUM(mrr), 0) AS scale_mrr FROM mrr_by_plan WHERE plan = 'scale'
),
top5 AS (
    SELECT COALESCE(SUM(mrr), 0) AS top5_mrr FROM (
        SELECT SUM(CASE WHEN LOWER(TRIM(billing_period)) = 'annual'
                        THEN COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0) / 12.0
                        ELSE COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0)
                   END) AS mrr
        FROM raw.subscriptions
        WHERE NULLIF(TRIM(ended_at), '') IS NULL
        GROUP BY workspace_id
        ORDER BY mrr DESC
        LIMIT 5
    ) x
),
leakage AS (
    SELECT
        COALESCE(SUM(CASE WHEN LOWER(TRIM(status)) IN ('failed', 'refunded')
                          THEN COALESCE(NULLIF(TRIM(amount), '')::NUMERIC, 0)
                     END), 0) AS real_leakage,
        COALESCE(SUM(CASE WHEN LOWER(TRIM(status)) = 'void'
                          THEN COALESCE(NULLIF(TRIM(amount), '')::NUMERIC, 0)
                     END), 0) AS billing_noise
    FROM raw.invoices
),
nov_churn AS (
    SELECT
        COUNT(*) AS churned_logos_nov,
        COALESCE(SUM(CASE WHEN LOWER(TRIM(billing_period)) = 'annual'
                          THEN COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0) / 12.0
                          ELSE COALESCE(NULLIF(TRIM(price_usd), '')::NUMERIC, 0)
                     END), 0) AS churn_mrr_nov
    FROM raw.subscriptions
    WHERE NULLIF(TRIM(ended_at), '') IS NOT NULL
      AND LOWER(TRIM(COALESCE(end_reason, ''))) <> 'upgraded'
      AND DATE_TRUNC('month', NULLIF(TRIM(ended_at), '')::TIMESTAMPTZ) = DATE '2026-11-01'
)
SELECT
    c.total_mrr::NUMERIC(12, 2) AS total_mrr,
    c.active_paid_logos,
    c.scale_logos,
    ROUND(100.0 * c.scale_logos / NULLIF(c.active_paid_logos, 0), 1) AS scale_logo_pct,
    ROUND(100.0 * ts.scale_mrr / NULLIF(c.total_mrr, 0), 1) AS scale_mrr_pct,
    ROUND(100.0 * t5.top5_mrr / NULLIF(c.total_mrr, 0), 1) AS top5_mrr_pct,
    l.real_leakage::NUMERIC(12, 2) AS real_leakage_usd,
    l.billing_noise::NUMERIC(12, 2) AS billing_noise_usd,
    n.churned_logos_nov,
    n.churn_mrr_nov::NUMERIC(12, 2) AS churn_mrr_nov,
    ROUND(100.0 * n.churn_mrr_nov / NULLIF(c.total_mrr + n.churn_mrr_nov, 0), 1) AS nov_churn_pct_of_start_mrr
FROM current_mrr c
CROSS JOIN top_scale_mrr ts
CROSS JOIN top5 t5
CROSS JOIN leakage l
CROSS JOIN nov_churn n;