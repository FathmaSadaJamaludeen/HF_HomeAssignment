import os
from pathlib import Path
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
import pandas as pd
import psycopg

DEFAULT_URL = "postgresql://postgres:sada@localhost:5432/hyreflow"
OUT_DIR = Path("outputs/charts")

# ---------------------------------------------------------------------------
# SQL constants
# ---------------------------------------------------------------------------
Q1_FALLBACK_SQL = """
WITH base AS (
    SELECT
        DATE(NULLIF(created_at::text, '')::timestamptz) AS run_date,
        EXTRACT(EPOCH FROM (
            NULLIF(finished_at::text, '')::timestamptz
            - NULLIF(started_at::text, '')::timestamptz
        )) AS duration_sec
    FROM raw.enrich_runs
    WHERE lower(trim(status)) IN ('succeeded', 'success')
      AND NULLIF(finished_at::text, '') IS NOT NULL
      AND NULLIF(started_at::text, '') IS NOT NULL
      AND NULLIF(created_at::text, '') IS NOT NULL
      AND NULLIF(started_at::text, '')::timestamptz
          >= NULLIF(created_at::text, '')::timestamptz
)
SELECT
    run_date,
    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY duration_sec) AS p50_sec,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration_sec) AS p95_sec,
    COUNT(*) AS n_runs
FROM base
WHERE run_date IS NOT NULL
  AND duration_sec IS NOT NULL
  AND duration_sec >= 0
GROUP BY run_date
ORDER BY run_date
"""

Q1_N_RUNS_SQL = """
SELECT
    DATE(NULLIF(created_at::text, '')::timestamptz) AS run_date,
    COUNT(*) AS n_runs
FROM raw.enrich_runs
WHERE lower(trim(status)) IN ('succeeded', 'success')
  AND NULLIF(finished_at::text, '') IS NOT NULL
  AND NULLIF(started_at::text, '') IS NOT NULL
  AND NULLIF(created_at::text, '') IS NOT NULL
  AND NULLIF(started_at::text, '')::timestamptz
      >= NULLIF(created_at::text, '')::timestamptz
GROUP BY 1
ORDER BY 1
"""

Q1B_LATENCY_SQL = """
WITH base AS (
    SELECT
        DATE(NULLIF(created_at::text, '')::timestamptz) AS run_date,
        EXTRACT(EPOCH FROM (
            NULLIF(finished_at::text, '')::timestamptz
            - NULLIF(started_at::text, '')::timestamptz
        )) AS exec_sec,
        EXTRACT(EPOCH FROM (
            NULLIF(started_at::text, '')::timestamptz
            - NULLIF(created_at::text, '')::timestamptz
        )) AS queue_sec,
        EXTRACT(EPOCH FROM (
            NULLIF(finished_at::text, '')::timestamptz
            - NULLIF(created_at::text, '')::timestamptz
        )) AS e2e_sec
    FROM raw.enrich_runs
    WHERE lower(trim(status)) IN ('succeeded', 'success')
      AND NULLIF(finished_at::text, '') IS NOT NULL
      AND NULLIF(started_at::text, '') IS NOT NULL
      AND NULLIF(created_at::text, '') IS NOT NULL
      AND NULLIF(started_at::text, '')::timestamptz
          >= NULLIF(created_at::text, '')::timestamptz
)
SELECT
    run_date,
    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY exec_sec)  AS exec_p50,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY exec_sec)  AS exec_p95,
    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY queue_sec) AS queue_p50,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY queue_sec) AS queue_p95,
    PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY e2e_sec)   AS e2e_p50,
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY e2e_sec)   AS e2e_p95
FROM base
WHERE run_date IS NOT NULL
GROUP BY run_date
ORDER BY run_date
"""

Q2_DETAIL_SQL = """
WITH dedup AS (
    SELECT DISTINCT ON (call_id)
        call_id,
        provider,
        key_type,
        outcome,
        http_status,
        called_at_utc
    FROM (
        SELECT
            COALESCE(payload->>'id', payload->>'call_id') AS call_id,
            lower(trim(payload->>'provider')) AS provider,
            lower(trim(COALESCE(payload->>'key', payload->>'key_type', 'managed'))) AS key_type,
            COALESCE(payload->>'result', payload->>'outcome') AS outcome,
            COALESCE(payload->>'status', payload->>'http_status') AS http_status,
            CASE
                WHEN payload->>'ts' ~ '^[0-9]+$'
                    THEN to_timestamp((payload->>'ts')::bigint / 1000.0) AT TIME ZONE 'UTC'
                WHEN NULLIF(payload->>'called_at', '') IS NOT NULL
                    THEN (payload->>'called_at')::timestamptz AT TIME ZONE 'UTC'
                ELSE NULL
            END AS called_at_utc
        FROM raw.provider_calls
        WHERE COALESCE(payload->>'id', payload->>'call_id') IS NOT NULL
          AND payload->>'provider' IS NOT NULL
    ) x
    WHERE called_at_utc IS NOT NULL
    ORDER BY call_id, called_at_utc
),
calls AS (
    SELECT
        provider,
        to_char(called_at_utc, 'YYYY-MM') AS month,
        COUNT(*) AS total_calls,
        COUNT(*) FILTER (WHERE key_type = 'managed') AS managed_calls,
        COUNT(*) FILTER (WHERE outcome = 'hit') AS hit_calls,
        COUNT(*) FILTER (WHERE outcome = 'miss') AS miss_calls,
        COUNT(*) FILTER (WHERE outcome IS NULL OR outcome = 'error') AS error_calls
    FROM dedup
    GROUP BY 1, 2
),
quotas AS (
    SELECT
        lower(trim(provider)) AS provider,
        month,
        NULLIF(monthly_quota_calls, '')::numeric AS quota_calls
    FROM raw.provider_quotas
)
SELECT
    COALESCE(q.provider, c.provider) AS provider,
    COALESCE(q.month, c.month) AS month,
    COALESCE(q.quota_calls, 0) AS quota_calls,
    COALESCE(c.total_calls, 0) AS total_calls,
    COALESCE(c.managed_calls, 0) AS managed_calls,
    COALESCE(c.hit_calls, 0) AS hit_calls,
    COALESCE(c.miss_calls, 0) AS miss_calls,
    COALESCE(c.error_calls, 0) AS error_calls,
    CASE
        WHEN COALESCE(q.quota_calls, 0) > 0
        THEN 100.0 * COALESCE(c.managed_calls, 0) / q.quota_calls
        ELSE NULL
    END AS quota_pct_used
FROM quotas q
FULL OUTER JOIN calls c
  ON q.provider = c.provider AND q.month = c.month
ORDER BY month, provider
"""

Q2_TOP_WORKSPACES_SQL = """
WITH dedup AS (
    SELECT DISTINCT ON (call_id)
        call_id,
        provider,
        key_type,
        workspace_id
    FROM (
        SELECT
            COALESCE(payload->>'id', payload->>'call_id') AS call_id,
            lower(trim(payload->>'provider')) AS provider,
            lower(trim(COALESCE(payload->>'key', payload->>'key_type', 'managed'))) AS key_type,
            COALESCE(payload->>'ws', payload->>'workspace_id', '<unknown>') AS workspace_id
        FROM raw.provider_calls
        WHERE COALESCE(payload->>'id', payload->>'call_id') IS NOT NULL
          AND payload->>'provider' IS NOT NULL
    ) x
    ORDER BY call_id
)
SELECT
    workspace_id,
    provider,
    COUNT(*) AS calls
FROM dedup
WHERE key_type = 'managed'
GROUP BY 1, 2
ORDER BY calls DESC
"""

Q2_DAILY_BURN_SQL = """
WITH dedup AS (
    SELECT DISTINCT ON (call_id)
        call_id,
        provider,
        key_type,
        called_at_utc
    FROM (
        SELECT
            COALESCE(payload->>'id', payload->>'call_id') AS call_id,
            lower(trim(payload->>'provider')) AS provider,
            lower(trim(COALESCE(payload->>'key', payload->>'key_type', 'managed'))) AS key_type,
            CASE
                WHEN payload->>'ts' ~ '^[0-9]+$'
                    THEN to_timestamp((payload->>'ts')::bigint / 1000.0) AT TIME ZONE 'UTC'
                WHEN NULLIF(payload->>'called_at', '') IS NOT NULL
                    THEN (payload->>'called_at')::timestamptz AT TIME ZONE 'UTC'
                ELSE NULL
            END AS called_at_utc
        FROM raw.provider_calls
        WHERE COALESCE(payload->>'id', payload->>'call_id') IS NOT NULL
          AND payload->>'provider' IS NOT NULL
    ) x
    WHERE called_at_utc IS NOT NULL
    ORDER BY call_id
)
SELECT
    provider,
    to_char(called_at_utc, 'YYYY-MM') AS month,
    called_at_utc::date AS day,
    COUNT(*) AS calls
FROM dedup
WHERE key_type = 'managed'
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3
"""

Q3_MARGIN_SQL = """
WITH calls_dedup AS (
    SELECT DISTINCT ON (call_id)
        call_id,
        workspace_id,
        key_type,
        cost_usd,
        outcome
    FROM (
        SELECT
            COALESCE(payload->>'id', payload->>'call_id') AS call_id,
            COALESCE(payload->>'ws', payload->>'workspace_id') AS workspace_id,
            lower(trim(COALESCE(payload->>'key', payload->>'key_type', 'managed'))) AS key_type,
            CASE
                WHEN NULLIF(payload->>'cost_usd', '') IS NOT NULL
                    THEN (payload->>'cost_usd')::numeric
                WHEN NULLIF(payload->>'vendor_cost_cents', '') IS NOT NULL
                    THEN (payload->>'vendor_cost_cents')::numeric / 100.0
                ELSE 0
            END AS cost_usd,
            COALESCE(payload->>'result', payload->>'outcome') AS outcome
        FROM raw.provider_calls
        WHERE COALESCE(payload->>'id', payload->>'call_id') IS NOT NULL
    ) x
    ORDER BY call_id
),
cost_ws AS (
    SELECT
        workspace_id,
        SUM(cost_usd) AS cost_usd,
        COUNT(*) AS managed_calls,
        COUNT(*) FILTER (WHERE outcome = 'hit') AS hit_calls,
        COUNT(*) FILTER (WHERE outcome = 'miss') AS miss_calls,
        COUNT(*) FILTER (WHERE outcome IS NULL OR outcome = 'error') AS error_calls
    FROM calls_dedup
    WHERE key_type = 'managed'
      AND workspace_id IS NOT NULL
      AND workspace_id <> '<unknown>'
    GROUP BY 1
),
charges AS (
    SELECT
        cl.workspace_id,
        NULLIF(cl.credits::text, '')::numeric AS credits,
        NULLIF(cl.at::text, '')::timestamptz AS at_ts
    FROM raw.credit_ledger cl
    WHERE lower(trim(cl.kind)) = 'charge'
      AND NULLIF(cl.at::text, '') IS NOT NULL
      AND NULLIF(cl.credits::text, '') IS NOT NULL
),
with_plan AS (
    SELECT
        c.workspace_id,
        c.credits,
        COALESCE(
            (
                SELECT wph.plan
                FROM raw.workspace_plan_history wph
                WHERE wph.workspace_id = c.workspace_id
                  AND NULLIF(wph.effective_from::text, '')::timestamptz <= c.at_ts
                ORDER BY NULLIF(wph.effective_from::text, '')::timestamptz DESC
                LIMIT 1
            ),
            (
                SELECT w.plan
                FROM raw.workspaces w
                WHERE w.workspace_id = c.workspace_id
                LIMIT 1
            )
        ) AS plan_at_charge
    FROM charges c
),
revenue AS (
    SELECT
        wp.workspace_id,
        SUM(wp.credits) AS net_charged_credits,
        SUM(wp.credits * COALESCE(NULLIF(p.usd_per_credit::text, '')::numeric, 0)) AS revenue_usd,
        MAX(lower(trim(wp.plan_at_charge))) AS plan
    FROM with_plan wp
    LEFT JOIN raw.plans p ON lower(trim(p.plan)) = lower(trim(wp.plan_at_charge))
    GROUP BY 1
)
SELECT
    COALESCE(r.workspace_id, c.workspace_id) AS workspace_id,
    r.plan,
    COALESCE(r.net_charged_credits, 0) AS net_charged_credits,
    COALESCE(r.revenue_usd, 0) AS revenue_usd,
    COALESCE(c.cost_usd, 0) AS cost_usd,
    COALESCE(r.revenue_usd, 0) - COALESCE(c.cost_usd, 0) AS margin_usd,
    CASE
        WHEN COALESCE(r.revenue_usd, 0) > 0
        THEN 100.0 * (COALESCE(r.revenue_usd, 0) - COALESCE(c.cost_usd, 0)) / r.revenue_usd
        ELSE NULL
    END AS margin_pct,
    COALESCE(c.managed_calls, 0) AS managed_calls,
    COALESCE(c.hit_calls, 0) AS hit_calls,
    COALESCE(c.miss_calls, 0) AS miss_calls,
    COALESCE(c.error_calls, 0) AS error_calls
FROM revenue r
FULL OUTER JOIN cost_ws c ON r.workspace_id = c.workspace_id
WHERE COALESCE(r.workspace_id, c.workspace_id) IS NOT NULL
  AND COALESCE(r.workspace_id, c.workspace_id) <> '<unknown>'
ORDER BY margin_usd ASC
"""

Q4_GROWTH_SQL = """
WITH runs_base AS (
    SELECT
        date_trunc('week', NULLIF(created_at::text, '')::timestamptz)::date AS week_start,
        lower(trim(status)) AS status_norm,
        COALESCE(NULLIF(attempt::text, '')::int, 1) AS attempt,
        COALESCE(NULLIF(requeue_count::text, '')::int, 0) AS requeue_count,
        fingerprint
    FROM raw.enrich_runs
    WHERE NULLIF(created_at::text, '') IS NOT NULL
),
weekly_runs AS (
    SELECT
        week_start,
        COUNT(*) AS raw_succeeded_rows,
        COUNT(DISTINCT fingerprint) AS unique_requests
    FROM runs_base
    WHERE status_norm IN ('succeeded', 'success')
      AND attempt = 1
      AND requeue_count = 0
      AND fingerprint IS NOT NULL
    GROUP BY week_start
),
weekly_signups AS (
    SELECT
        date_trunc('week', NULLIF(created_at::text, '')::timestamptz)::date AS week_start,
        COUNT(*) AS new_workspaces
    FROM raw.workspaces
    WHERE NULLIF(created_at::text, '') IS NOT NULL
    GROUP BY 1
),
meta AS (
    SELECT
        MAX(NULLIF(created_at::text, '')::timestamptz)::date AS max_date
    FROM raw.enrich_runs
)
SELECT
    COALESCE(wr.week_start, ws.week_start) AS week_start,
    COALESCE(wr.unique_requests, 0) AS unique_requests,
    COALESCE(wr.raw_succeeded_rows, 0) AS raw_succeeded_rows,
    COALESCE(ws.new_workspaces, 0) AS new_workspaces,
    ((COALESCE(wr.week_start, ws.week_start) + INTERVAL '6 days')::date >= (SELECT max_date FROM meta)) AS is_partial_week,
    (SELECT max_date FROM meta) AS data_cutoff
FROM weekly_runs wr
FULL OUTER JOIN weekly_signups ws ON ws.week_start = wr.week_start
ORDER BY 1
"""

Q4_MRR_SQL = """
WITH subs AS (
    SELECT
        subscription_id,
        workspace_id,
        lower(trim(plan)) AS plan,
        lower(trim(billing_period)) AS billing_period,
        NULLIF(price_usd::text, '')::numeric AS price_usd,
        NULLIF(started_at::text, '')::timestamptz AS started_at,
        NULLIF(ended_at::text, '')::timestamptz AS ended_at,
        lower(trim(COALESCE(end_reason, ''))) AS end_reason,
        CASE
            WHEN lower(trim(billing_period)) = 'annual'
                THEN NULLIF(price_usd::text, '')::numeric / 12.0
            ELSE NULLIF(price_usd::text, '')::numeric
        END AS mrr
    FROM raw.subscriptions
    WHERE NULLIF(started_at::text, '') IS NOT NULL
),
upgrades AS (
    SELECT
        old.workspace_id,
        old.subscription_id AS old_sub,
        new.subscription_id AS new_sub,
        old.mrr AS old_mrr,
        new.mrr AS new_mrr,
        new.started_at AS upgrade_at
    FROM subs old
    JOIN subs new
      ON old.workspace_id = new.workspace_id
     AND old.end_reason = 'upgraded'
     AND old.ended_at = new.started_at
     AND old.subscription_id <> new.subscription_id
),
bounds AS (
    SELECT generate_series(
        date_trunc('month', (SELECT MIN(started_at) FROM subs))::date,
        date_trunc('month', (
            SELECT MAX(GREATEST(started_at, COALESCE(ended_at, started_at))) FROM subs
        ))::date,
        interval '1 month'
    )::date AS month_start
),
bounds2 AS (
    SELECT month_start, (month_start + interval '1 month')::date AS next_month
    FROM bounds
),
start_end AS (
    SELECT
        b.month_start,
        b.next_month,
        COALESCE((SELECT SUM(s.mrr) FROM subs s
            WHERE s.started_at < (b.month_start::timestamp AT TIME ZONE 'UTC')
              AND (s.ended_at IS NULL
                   OR s.ended_at >= (b.month_start::timestamp AT TIME ZONE 'UTC'))
        ), 0) AS starting_mrr,
        COALESCE((SELECT SUM(s.mrr) FROM subs s
            WHERE s.started_at < (b.next_month::timestamp AT TIME ZONE 'UTC')
              AND (s.ended_at IS NULL
                   OR s.ended_at >= (b.next_month::timestamp AT TIME ZONE 'UTC'))
        ), 0) AS ending_mrr,
        COALESCE((SELECT COUNT(DISTINCT s.workspace_id) FROM subs s
            WHERE s.started_at < (b.next_month::timestamp AT TIME ZONE 'UTC')
              AND (s.ended_at IS NULL
                   OR s.ended_at >= (b.next_month::timestamp AT TIME ZONE 'UTC'))
        ), 0) AS ending_logos,
        COALESCE((SELECT COUNT(DISTINCT s.workspace_id) FROM subs s
            WHERE s.started_at < (b.month_start::timestamp AT TIME ZONE 'UTC')
              AND (s.ended_at IS NULL
                   OR s.ended_at >= (b.month_start::timestamp AT TIME ZONE 'UTC'))
        ), 0) AS starting_logos
    FROM bounds2 b
),
new_biz AS (
    SELECT
        date_trunc('month', s.started_at AT TIME ZONE 'UTC')::date AS month_start,
        SUM(s.mrr) AS new_mrr,
        COUNT(DISTINCT s.workspace_id) AS new_logos
    FROM subs s
    WHERE NOT EXISTS (
        SELECT 1 FROM subs prev
        WHERE prev.workspace_id = s.workspace_id
          AND prev.subscription_id <> s.subscription_id
          AND prev.started_at < s.started_at
    )
    GROUP BY 1
),
upg AS (
    SELECT
        date_trunc('month', u.upgrade_at AT TIME ZONE 'UTC')::date AS month_start,
        SUM(GREATEST(u.new_mrr - u.old_mrr, 0)) AS expansion_mrr,
        SUM(GREATEST(u.old_mrr - u.new_mrr, 0)) AS contraction_mrr
    FROM upgrades u
    GROUP BY 1
),
churn AS (
    SELECT
        date_trunc('month', s.ended_at AT TIME ZONE 'UTC')::date AS month_start,
        SUM(s.mrr) AS churn_mrr,
        COUNT(DISTINCT s.workspace_id) AS churned_logos
    FROM subs s
    WHERE s.ended_at IS NOT NULL
      AND s.end_reason <> 'upgraded'
    GROUP BY 1
)
SELECT
    se.month_start,
    to_char(se.month_start, 'YYYY-MM') AS month,
    se.starting_mrr,
    COALESCE(nb.new_mrr, 0) AS new_mrr,
    COALESCE(upg.expansion_mrr, 0) AS expansion_mrr,
    COALESCE(upg.contraction_mrr, 0) AS contraction_mrr,
    COALESCE(ch.churn_mrr, 0) AS churn_mrr,
    se.ending_mrr,
    se.starting_logos,
    se.ending_logos,
    COALESCE(nb.new_logos, 0) AS new_logos,
    COALESCE(ch.churned_logos, 0) AS churned_logos,
    CASE WHEN se.starting_mrr > 0
         THEN 100.0 * (
             se.starting_mrr
             + COALESCE(upg.expansion_mrr, 0)
             - COALESCE(upg.contraction_mrr, 0)
             - COALESCE(ch.churn_mrr, 0)
         ) / se.starting_mrr
         ELSE NULL
    END AS nrr_pct,
    CASE WHEN se.starting_logos > 0
         THEN 100.0 * COALESCE(ch.churned_logos, 0) / se.starting_logos
         ELSE NULL
    END AS gross_logo_churn_pct
FROM start_end se
LEFT JOIN new_biz nb ON nb.month_start = se.month_start
LEFT JOIN upg ON upg.month_start = se.month_start
LEFT JOIN churn ch ON ch.month_start = se.month_start
ORDER BY se.month_start
"""

Q4_MONTHLY_RUNS_SQL = """
SELECT
    to_char(date_trunc('month', NULLIF(created_at::text, '')::timestamptz AT TIME ZONE 'UTC'), 'YYYY-MM') AS month,
    COUNT(DISTINCT fingerprint) AS unique_requests
FROM raw.enrich_runs
WHERE lower(trim(status)) IN ('succeeded', 'success')
  AND COALESCE(NULLIF(attempt::text, ''), '1')::int = 1
  AND COALESCE(NULLIF(requeue_count::text, ''), '0')::int = 0
  AND fingerprint IS NOT NULL
  AND NULLIF(created_at::text, '') IS NOT NULL
GROUP BY 1
ORDER BY 1
"""

Q5_UNIQUE_PEOPLE_SQL = """
SELECT COUNT(*) AS unique_people FROM analytics.dim_people
"""

Q5_SOURCE_COMBOS_SQL = """
SELECT sources_present, COUNT(*) AS people
FROM analytics.dim_people
GROUP BY 1
ORDER BY 2 DESC
"""

Q5_FIELD_QUALITY_SQL = """
SELECT source, field_name, total_records, non_null_count, valid_count,
       fill_rate, validity_rate, quality_score
FROM analytics.source_field_quality
ORDER BY field_name, source
"""

Q5_CROSS_AGREEMENT_SQL = """
SELECT source_a, source_b, field_name, n_overlap, n_agree, agreement_rate
FROM analytics.cross_source_agreement
ORDER BY field_name, source_a, source_b
"""

Q5_PEOPLE_DEDUP_LEGACY_SQL = """
SELECT source, mapped_records, unique_people_represented
FROM analytics.vw_q5_people_dedup_summary
"""

Q6_CHANNELS_SQL = """
SELECT *
FROM analytics.vw_q6_marketing_channels
ORDER BY attribution_model, active_mrr_usd DESC
"""

# ---------------------------------------------------------------------------
# Q7 queries
# ---------------------------------------------------------------------------
Q7_ACTIVE_MRR_SQL = """
SELECT plan, active_subscriptions, mrr_usd
FROM analytics.vw_q7_active_mrr
ORDER BY mrr_usd DESC
"""

Q7_INVOICE_LEAKAGE_SQL = """
SELECT status, leakage_bucket, invoice_count, total_amount_usd
FROM analytics.vw_q7_invoice_leakage
WHERE status <> 'paid'
ORDER BY total_amount_usd DESC
"""

Q7_MRR_CONCENTRATION_SQL = """
SELECT workspace_id, plan, mrr, customer_rank, total_mrr, pct_of_total, cohort
FROM analytics.vw_q7_mrr_concentration
ORDER BY customer_rank
"""

Q7_CHURN_ANALYSIS_SQL = """
SELECT churn_month, churned_logos, mrr_lost,
       scale_churned, growth_churned, starter_churned,
       scale_mrr_lost, growth_mrr_lost, starter_mrr_lost
FROM analytics.vw_q7_churn_analysis
ORDER BY churn_month
"""

Q7_DUNNING_SQL = """
SELECT workspace_id, failed_invoice_count, total_failed_usd,
       first_failed_at, last_failed_at, days_since_first_failure,
       has_active_sub, active_mrr, last_paid_at,
       dunning_status, recommended_action
FROM analytics.vw_q7_failed_invoice_watchlist
ORDER BY total_failed_usd DESC
"""

Q7_SNAPSHOT_SQL = """
SELECT total_mrr, active_paid_logos, scale_logos, scale_logo_pct,
       scale_mrr_pct, top5_mrr_pct, real_leakage_usd, billing_noise_usd,
       churned_logos_nov, churn_mrr_nov, nov_churn_pct_of_start_mrr
FROM analytics.vw_q7_revops_snapshot
"""


def query_df(conn, sql: str) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(sql)
        cols = [d.name for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def try_query_df(conn, sql: str) -> pd.DataFrame:
    try:
        return query_df(conn, sql)
    except Exception as exc:
        conn.rollback()
        print(f"Skipping chart query due to error: {exc}")
        return pd.DataFrame()


# ---------------------------------------------------------------------------
# Q2 / Q3 / Q4 / Q4b / Q5 / Q6 builders — unchanged from previous versions
# ---------------------------------------------------------------------------
def build_q2_charts(conn, out_dir: Path) -> None:
    df = try_query_df(conn, Q2_DETAIL_SQL)
    if df.empty:
        print("Q2: no provider call/quota data; skipping Q2 charts.")
        return

    num_cols = [
        "quota_calls", "total_calls", "managed_calls",
        "hit_calls", "miss_calls", "error_calls", "quota_pct_used",
    ]
    for c in num_cols:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df["provider"] = df["provider"].astype(str)
    df["month"] = df["month"].astype(str)

    months_with_calls = set(df.loc[df["managed_calls"].fillna(0) > 0, "month"])
    months_with_quota = set(df.loc[df["quota_calls"].fillna(0) > 0, "month"])
    print("Q2 months with managed calls:", sorted(months_with_calls))
    print("Q2 months with quota rows:", sorted(months_with_quota))
    missing_quota = sorted(months_with_calls - months_with_quota)
    if missing_quota:
        print("Q2 WARNING: calls present in months with no quota row:", missing_quota)
    zero_call_months = sorted(months_with_quota - months_with_calls)
    if zero_call_months:
        print("Q2 NOTE: quota rows with zero managed calls:", zero_call_months)

    df_pct = df.dropna(subset=["quota_pct_used"]).copy()
    if not df_pct.empty:
        piv_pct = df_pct.pivot(index="month", columns="provider", values="quota_pct_used")
        fig, ax = plt.subplots(figsize=(11, 5))
        piv_pct.plot(kind="bar", ax=ax)
        ax.axhline(100, color="red", linestyle="--", linewidth=1.2, label="100% quota")
        for container in ax.containers:
            for bar in container:
                h = bar.get_height()
                if pd.notna(h) and h >= 100:
                    ax.text(
                        bar.get_x() + bar.get_width() / 2, h + 1.5, f"{h:.0f}%",
                        ha="center", va="bottom", fontsize=7, color="red", fontweight="bold",
                    )
        ax.set_title("Q2: Provider Quota Used (%) by Month (deduplicated, managed calls)")
        ax.set_xlabel("Month")
        ax.set_ylabel("Quota Used (%)")
        ax.tick_params(axis="x", rotation=45)
        ax.legend(loc="upper left", fontsize=8)
        fig.tight_layout()
        fig.savefig(out_dir / "q2_provider_quota.png", dpi=200)
        plt.close(fig)

    df_vol = df[df["managed_calls"].fillna(0) > 0].copy()
    if not df_vol.empty:
        fig, axes = plt.subplots(1, 2, figsize=(13, 4.8))
        piv_vol = df_vol.pivot_table(
            index="month", columns="provider", values="managed_calls", aggfunc="sum"
        ).fillna(0.0)
        piv_vol.plot(kind="bar", ax=axes[0])
        axes[0].set_title("Q2: Managed Provider Calls by Month")
        axes[0].set_xlabel("Month")
        axes[0].set_ylabel("Calls")
        axes[0].tick_params(axis="x", rotation=45)
        axes[0].legend(fontsize=8)

        row_totals = piv_vol.sum(axis=1).replace(0, pd.NA)
        share = piv_vol.div(row_totals, axis=0).fillna(0.0) * 100.0
        share.plot(kind="bar", stacked=True, ax=axes[1])
        axes[1].set_title("Q2: Share of Managed Calls by Provider (%)")
        axes[1].set_xlabel("Month")
        axes[1].set_ylabel("% of total managed calls")
        axes[1].tick_params(axis="x", rotation=45)
        axes[1].legend(fontsize=8, loc="upper left")
        fig.tight_layout()
        fig.savefig(out_dir / "q2_provider_volume_share.png", dpi=200)
        plt.close(fig)

    df_ws = try_query_df(conn, Q2_TOP_WORKSPACES_SQL)
    if not df_ws.empty:
        df_ws["calls"] = pd.to_numeric(df_ws["calls"], errors="coerce").fillna(0)
        df_ws["workspace_id"] = df_ws["workspace_id"].astype(str)
        df_ws["provider"] = df_ws["provider"].astype(str)
        top_ws = (
            df_ws.groupby("workspace_id")["calls"]
            .sum().sort_values(ascending=False).head(15).index
        )
        df_top = df_ws[df_ws["workspace_id"].isin(top_ws)]
        piv_ws = df_top.pivot_table(
            index="workspace_id", columns="provider", values="calls", aggfunc="sum"
        ).fillna(0.0).reindex(top_ws)
        fig, ax = plt.subplots(figsize=(11, 5))
        piv_ws.plot(kind="bar", stacked=True, ax=ax)
        ax.set_title("Q2: Top 15 Workspaces by Managed Provider Calls (all months)")
        ax.set_xlabel("Workspace")
        ax.set_ylabel("Calls")
        ax.tick_params(axis="x", rotation=45)
        ax.legend(fontsize=8, loc="upper right")
        fig.tight_layout()
        fig.savefig(out_dir / "q2_provider_top_workspaces.png", dpi=200)
        plt.close(fig)

    df_burn = try_query_df(conn, Q2_DAILY_BURN_SQL)
    if not df_burn.empty:
        df_burn["day"] = pd.to_datetime(df_burn["day"])
        df_burn["calls"] = pd.to_numeric(df_burn["calls"], errors="coerce").fillna(0)
        df_burn["provider"] = df_burn["provider"].astype(str)
        df_burn["month"] = df_burn["month"].astype(str)
        latest_month = df_burn["month"].max()
        df_latest = df_burn[df_burn["month"] == latest_month].copy()
        q_latest = df[df["month"] == latest_month][["provider", "quota_calls"]].dropna()
        q_map = dict(zip(q_latest["provider"], q_latest["quota_calls"]))
        ym = pd.to_datetime(latest_month + "-01")
        days_in_month = ym.days_in_month
        month_end = ym + pd.offsets.MonthEnd(1)
        fig, axes = plt.subplots(1, 2, figsize=(13, 4.8))
        print(f"Q2 burn projection for {latest_month}:")
        for prov, grp in df_latest.groupby("provider"):
            quota = q_map.get(prov)
            if not quota or quota <= 0:
                continue
            grp = grp.sort_values("day").copy()
            grp["cum"] = grp["calls"].cumsum()
            grp["pct"] = 100.0 * grp["cum"] / quota
            line, = axes[0].plot(grp["day"], grp["pct"], marker="o", markersize=2, label=prov)
            days_elapsed = int(grp["day"].max().day)
            if days_elapsed > 0:
                run_rate_pct = grp["pct"].iloc[-1] / days_elapsed
                projected_pct = run_rate_pct * days_in_month
                axes[0].plot([grp["day"].max(), month_end],
                             [grp["pct"].iloc[-1], projected_pct],
                             linestyle="--", alpha=0.7, color=line.get_color())
                total_calls = grp["calls"].sum()
                projected_calls = total_calls / days_elapsed * days_in_month
                print(
                    f"  {prov}: {total_calls:,.0f} calls in {days_elapsed} days; "
                    f"quota {quota:,.0f}; projected month-end {projected_calls:,.0f} "
                    f"({projected_pct:.0f}% of quota)"
                )
        axes[0].axhline(100, color="red", linestyle="--", linewidth=1.2)
        axes[0].set_title(f"Q2: {latest_month} Cumulative Quota Burn (% of quota)\n"
                          "dashed = run-rate projection to month-end")
        axes[0].set_ylabel("% of monthly quota used")
        axes[0].set_xlabel("Day")
        axes[0].tick_params(axis="x", rotation=30)
        axes[0].legend(fontsize=8, loc="upper left")
        df_res = df[df["month"] == latest_month].copy()
        res_cols = ["hit_calls", "miss_calls", "error_calls"]
        if not df_res.empty and df_res[res_cols].fillna(0).sum().sum() > 0:
            piv_res = df_res.set_index("provider")[res_cols].fillna(0.0)
            piv_res = piv_res.rename(columns={
                "hit_calls": "hit", "miss_calls": "miss", "error_calls": "error",
            })
            piv_res.plot(kind="bar", stacked=True, ax=axes[1])
            axes[1].set_title(f"Q2: {latest_month} Call Result Breakdown by Provider")
            axes[1].set_ylabel("Calls")
            axes[1].set_xlabel("Provider")
            axes[1].tick_params(axis="x", rotation=30)
            axes[1].legend(fontsize=8)
        fig.tight_layout()
        fig.savefig(out_dir / "q2_provider_burn_forecast.png", dpi=200)
        plt.close(fig)


def build_q3_charts(conn, out_dir: Path) -> None:
    df_legacy = try_query_df(
        conn,
        """
        SELECT workspace_id, plan, net_charged_credits, estimated_credit_revenue_usd
        FROM analytics.vw_q3_workspace_economics
        ORDER BY net_charged_credits DESC
        LIMIT 15
        """,
    )
    if not df_legacy.empty:
        plt.figure(figsize=(10, 4.5))
        plt.bar(df_legacy["workspace_id"], df_legacy["net_charged_credits"])
        plt.title("Q3: Top 15 Workspaces by Net Charged Credits")
        plt.xlabel("Workspace")
        plt.ylabel("Net Charged Credits")
        plt.xticks(rotation=45)
        plt.tight_layout()
        plt.savefig(out_dir / "q3_top_credit_workspaces.png", dpi=200)
        plt.close()

    df = try_query_df(conn, Q3_MARGIN_SQL)
    if df.empty:
        print("Q3: no margin data available; skipping margin charts.")
        return

    num_cols = [
        "net_charged_credits", "revenue_usd", "cost_usd", "margin_usd",
        "margin_pct", "managed_calls", "hit_calls", "miss_calls", "error_calls",
    ]
    for c in num_cols:
        df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0.0)
    df["workspace_id"] = df["workspace_id"].astype(str)

    total_rev = df["revenue_usd"].sum()
    total_cost = df["cost_usd"].sum()
    total_margin = df["margin_usd"].sum()
    losers = df[df["margin_usd"] < 0].sort_values("margin_usd")

    print(f"\nQ3 margin summary ({len(df)} workspaces):")
    print(f"  Total revenue:  ${total_rev:,.2f}")
    print(f"  Total cost:     ${total_cost:,.2f}")
    print(f"  Total margin:   ${total_margin:,.2f}")
    print(f"  Unprofitable workspaces: {len(losers)}")
    if not losers.empty:
        print("  Top losers (by margin):")
        for _, row in losers.head(10).iterrows():
            calls = max(row["managed_calls"], 1)
            miss_pct = 100.0 * row["miss_calls"] / calls
            print(
                f"    {row['workspace_id']}: rev ${row['revenue_usd']:,.2f} | "
                f"cost ${row['cost_usd']:,.2f} | margin ${row['margin_usd']:,.2f} | "
                f"plan={row['plan']} | calls={int(row['managed_calls'])} | miss%={miss_pct:.0f}"
            )

    top_losers = df.sort_values("margin_usd").head(15)
    if not top_losers.empty:
        fig, ax = plt.subplots(figsize=(11, 5))
        colors = ["#c0392b" if m < 0 else "#27ae60" for m in top_losers["margin_usd"]]
        bars = ax.bar(top_losers["workspace_id"], top_losers["margin_usd"], color=colors)
        ax.axhline(0, color="black", linewidth=0.8)
        for bar, val in zip(bars, top_losers["margin_usd"]):
            if val < 0:
                ax.text(bar.get_x() + bar.get_width() / 2, val - abs(val) * 0.03,
                        f"${val:,.0f}", ha="center", va="top",
                        fontsize=7, color="red", fontweight="bold")
        ax.set_title("Q3: 15 Lowest-Margin Workspaces (Revenue − Managed Cost)")
        ax.set_xlabel("Workspace")
        ax.set_ylabel("Margin (USD)")
        ax.tick_params(axis="x", rotation=45)
        fig.tight_layout()
        fig.savefig(out_dir / "q3_lowest_margin_workspaces.png", dpi=200)
        plt.close(fig)

    top_cost = df.sort_values("cost_usd", ascending=False).head(20)
    if not top_cost.empty:
        fig, ax = plt.subplots(figsize=(13, 5))
        x = range(len(top_cost))
        w = 0.38
        ax.bar([i - w / 2 for i in x], top_cost["revenue_usd"], width=w,
               label="Revenue (USD)", color="tab:green")
        ax.bar([i + w / 2 for i in x], top_cost["cost_usd"], width=w,
               label="Cost (USD)", color="tab:red")
        ax.set_xticks(list(x))
        ax.set_xticklabels(top_cost["workspace_id"], rotation=45)
        ax.set_title("Q3: Top 20 Workspaces by Managed Cost — Revenue vs Cost")
        ax.set_ylabel("USD")
        ax.legend()
        fig.tight_layout()
        fig.savefig(out_dir / "q3_revenue_vs_cost.png", dpi=200)
        plt.close(fig)

    if not df.empty:
        fig, ax = plt.subplots(figsize=(9, 6))
        max_val = max(df["revenue_usd"].max(), df["cost_usd"].max(), 1.0)
        ax.plot([0, max_val], [0, max_val], linestyle="--", color="gray", label="Break-even")
        colors = ["#c0392b" if m < 0 else "#27ae60" for m in df["margin_usd"]]
        ax.scatter(df["revenue_usd"], df["cost_usd"], c=colors, s=50, alpha=0.7,
                   edgecolors="black", linewidth=0.5)
        for _, row in df.iterrows():
            if row["margin_usd"] < 0 or row["cost_usd"] > total_cost * 0.08:
                ax.annotate(row["workspace_id"], (row["revenue_usd"], row["cost_usd"]),
                            fontsize=7, xytext=(3, 3), textcoords="offset points")
        ax.set_xlabel("Revenue (USD)")
        ax.set_ylabel("Managed Provider Cost (USD)")
        ax.set_title("Q3: Revenue vs Managed Provider Cost per Workspace\nred = margin < 0")
        ax.legend()
        ax.grid(alpha=0.3)
        fig.tight_layout()
        fig.savefig(out_dir / "q3_margin_scatter.png", dpi=200)
        plt.close(fig)

    df_plan = try_query_df(
        conn,
        "SELECT lower(trim(plan)) AS plan, NULLIF(usd_per_credit::text, '')::numeric AS usd_per_credit FROM raw.plans",
    )
    if not df_plan.empty:
        df_plan["usd_per_credit"] = pd.to_numeric(df_plan["usd_per_credit"], errors="coerce").fillna(0)
        plan_price = dict(zip(df_plan["plan"].astype(str), df_plan["usd_per_credit"]))
        df_eco = df[(df["net_charged_credits"] > 0) & (df["cost_usd"] > 0)].copy()
        if not df_eco.empty:
            df_eco["effective_cost_per_credit"] = df_eco["cost_usd"] / df_eco["net_charged_credits"]
            df_eco["plan_price_per_credit"] = df_eco["plan"].astype(str).map(plan_price).fillna(0)
            df_eco["unit_margin"] = df_eco["plan_price_per_credit"] - df_eco["effective_cost_per_credit"]
            df_eco_sorted = df_eco.sort_values("unit_margin").head(20)
            if not df_eco_sorted.empty:
                fig, ax = plt.subplots(figsize=(11, 5))
                colors = ["#c0392b" if m < 0 else "#27ae60" for m in df_eco_sorted["unit_margin"]]
                ax.bar(df_eco_sorted["workspace_id"], df_eco_sorted["unit_margin"], color=colors)
                ax.axhline(0, color="black", linewidth=0.8)
                ax.set_title("Q3: Unit Economics — Plan Price/Credit minus Effective Cost/Credit")
                ax.set_xlabel("Workspace")
                ax.set_ylabel("USD per credit")
                ax.tick_params(axis="x", rotation=45)
                fig.tight_layout()
                fig.savefig(out_dir / "q3_unit_economics.png", dpi=200)
                plt.close(fig)


def build_q4_charts(conn, out_dir: Path) -> None:
    df_q4 = try_query_df(conn, Q4_GROWTH_SQL)
    if df_q4.empty:
        print("Q4: no growth data; skipping Q4 chart.")
        return

    df_q4["week_start"] = pd.to_datetime(df_q4["week_start"])
    df_q4["unique_requests"] = pd.to_numeric(df_q4["unique_requests"], errors="coerce").fillna(0)
    df_q4["raw_succeeded_rows"] = pd.to_numeric(df_q4["raw_succeeded_rows"], errors="coerce").fillna(0)
    df_q4["new_workspaces"] = pd.to_numeric(df_q4["new_workspaces"], errors="coerce").fillna(0)
    df_q4["is_partial_week"] = df_q4["is_partial_week"].fillna(False).astype(bool)
    df_q4 = df_q4.sort_values("week_start").reset_index(drop=True)

    data_cutoff = df_q4["data_cutoff"].iloc[0]
    n_partial = int(df_q4["is_partial_week"].sum())
    dup_drop = df_q4["raw_succeeded_rows"].sum() - df_q4["unique_requests"].sum()

    print(
        f"\nQ4: deduplicated weeks={len(df_q4)}, "
        f"data cutoff={data_cutoff}, partial weeks={n_partial}, "
        f"duplicate submissions removed={int(dup_drop)}"
    )

    first_nonzero = df_q4.loc[df_q4["unique_requests"] > 0, "week_start"]
    if not first_nonzero.empty:
        df_q4 = df_q4[df_q4["week_start"] >= first_nonzero.min()].reset_index(drop=True)

    fig, ax = plt.subplots(figsize=(12, 5))
    labels = df_q4["week_start"].dt.strftime("%Y-%m-%d").tolist()
    x = range(len(df_q4))
    colors = ["#95a5a6" if p else "tab:blue" for p in df_q4["is_partial_week"]]
    ax.bar(list(x), df_q4["unique_requests"], color=colors, label="Enrich Runs (unique requests)")
    max_unique = max(df_q4["unique_requests"].max(), 1)
    for i, (val, partial) in enumerate(zip(df_q4["unique_requests"], df_q4["is_partial_week"])):
        if partial:
            ax.text(i, val + max_unique * 0.015, "partial", ha="center", fontsize=7, color="#7f8c8d")
    ax.set_xticks(list(x))
    ax.set_xticklabels(labels, rotation=45)
    ax.set_xlabel("Week Start")
    ax.set_ylabel("Unique Enrich Requests")
    ax.set_title("Q4: Weekly Deduplicated Enrich Runs and New Workspaces\n"
                 "Succeeded first-attempt runs only, deduped by fingerprint; last week partial")

    ax2 = ax.twinx()
    ax2.plot(list(x), df_q4["new_workspaces"], marker="o", color="black",
             linewidth=1.5, label="New Workspaces")
    ax2.set_ylabel("New Workspaces")

    if not df_q4.empty:
        max_signup_idx = int(df_q4["new_workspaces"].idxmax())
        max_signup_val = df_q4.loc[max_signup_idx, "new_workspaces"]
        if max_signup_val >= 6:
            ax2.annotate(f"peak signups: {int(max_signup_val)} (verify)",
                         xy=(max_signup_idx, max_signup_val),
                         xytext=(max_signup_idx, max_signup_val + 1.2),
                         ha="center", fontsize=7,
                         arrowprops=dict(arrowstyle="->", lw=0.8, color="black"))

    handles1, labels1 = ax.get_legend_handles_labels()
    handles2, labels2 = ax2.get_legend_handles_labels()
    ax.legend(handles1 + handles2, labels1 + labels2, loc="upper left")
    fig.tight_layout()
    fig.savefig(out_dir / "q4_weekly_growth.png", dpi=200)
    plt.close(fig)


def build_q4b_charts(conn, out_dir: Path) -> None:
    df = try_query_df(conn, Q4_MRR_SQL)
    if df.empty:
        print("Q4b: no subscription data; skipping MRR bridge / logos charts.")
        return

    base_cols = [
        "starting_mrr", "new_mrr", "expansion_mrr", "contraction_mrr", "churn_mrr",
        "ending_mrr", "starting_logos", "ending_logos", "new_logos", "churned_logos",
    ]
    for c in base_cols:
        df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0.0)
    for c in ["nrr_pct", "gross_logo_churn_pct"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df["month"] = df["month"].astype(str)
    df = df.sort_values("month").reset_index(drop=True)

    print("\nQ4b MRR bridge (monthly, annual normalized /12):")
    for _, r in df.iterrows():
        nrr = r["nrr_pct"]
        churn_pct = r["gross_logo_churn_pct"]
        nrr_s = f"{nrr:.1f}%" if pd.notna(nrr) else "n/a"
        churn_s = f"{churn_pct:.1f}%" if pd.notna(churn_pct) else "n/a"
        print(
            f"  {r['month']}: start ${r['starting_mrr']:,.2f} "
            f"+ new ${r['new_mrr']:,.2f} "
            f"+ exp ${r['expansion_mrr']:,.2f} "
            f"- contr ${r['contraction_mrr']:,.2f} "
            f"- churn ${r['churn_mrr']:,.2f} "
            f"= end ${r['ending_mrr']:,.2f} | "
            f"logos {int(r['starting_logos'])} +{int(r['new_logos'])} "
            f"-{int(r['churned_logos'])} = {int(r['ending_logos'])} | "
            f"NRR {nrr_s} | logo churn {churn_s}"
        )

    months = df["month"].tolist()
    x = list(range(len(df)))

    width = 0.13
    offsets = [-2.5 * width, -1.5 * width, -0.5 * width,
               0.5 * width, 1.5 * width, 2.5 * width]

    fig, ax = plt.subplots(figsize=(13, 5))
    for i, row in df.iterrows():
        start = row["starting_mrr"]
        new = row["new_mrr"]
        exp = row["expansion_mrr"]
        contr = row["contraction_mrr"]
        churn = row["churn_mrr"]
        end = row["ending_mrr"]

        ax.bar(i + offsets[0], start, width=width, color="#bdc3c7",
               label="Starting MRR" if i == 0 else "")
        ax.bar(i + offsets[1], new, bottom=start, width=width, color="#27ae60",
               label="New MRR" if i == 0 else "")
        b_exp = start + new
        ax.bar(i + offsets[2], exp, bottom=b_exp, width=width, color="#2ecc71",
               label="Expansion" if i == 0 else "")
        b_contr = b_exp + exp
        ax.bar(i + offsets[3], -contr if contr > 0 else 0, bottom=b_contr,
               width=width, color="#e67e22", label="Contraction" if i == 0 else "")
        b_churn = b_contr - contr
        ax.bar(i + offsets[4], -churn if churn > 0 else 0, bottom=b_churn,
               width=width, color="#c0392b", label="Churn" if i == 0 else "")
        ax.bar(i + offsets[5], end, width=width, color="#2c3e50",
               label="Ending MRR" if i == 0 else "")

        ax.text(i + offsets[5], end + max(df["ending_mrr"].max(), 1) * 0.02,
                f"${end / 1000:,.1f}k", ha="center", fontsize=7, fontweight="bold")

    ax.set_xticks(x)
    ax.set_xticklabels(months)
    ax.set_ylabel("MRR (USD)")
    ax.set_title("Q4: Monthly MRR Bridge (annual subscriptions normalized to /12)")
    ax.legend(fontsize=8, loc="upper left")
    fig.tight_layout()
    fig.savefig(out_dir / "q4_mrr_bridge.png", dpi=200)
    plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(13, 4.8))
    w = 0.36
    axes[0].bar([i - w / 2 for i in x], df["ending_logos"], width=w,
                color="tab:blue", label="Ending active paying logos")
    axes[0].bar([i + w / 2 for i in x], df["starting_logos"], width=w,
                color="lightgray", label="Starting logos")
    axes[0].set_xticks(x)
    axes[0].set_xticklabels(months)
    axes[0].set_ylabel("Logos")
    axes[0].set_title("Q4: Active Paying Logos (start vs end of month)")
    axes[0].legend(fontsize=8)

    axes[1].bar([i - w / 2 for i in x], df["new_logos"], width=w,
                color="tab:green", label="New logos")
    axes[1].bar([i + w / 2 for i in x], df["churned_logos"], width=w,
                color="tab:red", label="Churned logos")
    axes[1].set_xticks(x)
    axes[1].set_xticklabels(months)
    axes[1].set_ylabel("Logos")
    axes[1].set_title("Q4: New vs Churned Paying Logos")
    axes[1].legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(out_dir / "q4_logo_movement.png", dpi=200)
    plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(12, 4.5))
    axes[0].plot(months, df["nrr_pct"], marker="o", color="tab:blue",
                 label="NRR % (monthly)")
    axes[0].axhline(100, color="gray", linestyle="--", linewidth=1)
    axes[0].set_title("Q4: Net Revenue Retention (%)")
    axes[0].set_ylabel("%")
    axes[0].tick_params(axis="x", rotation=30)
    axes[0].legend()
    axes[0].grid(alpha=0.3)

    axes[1].plot(months, df["gross_logo_churn_pct"], marker="o", color="tab:red",
                 label="Gross logo churn %")
    axes[1].set_title("Q4: Gross Logo Churn (%)")
    axes[1].set_ylabel("%")
    axes[1].tick_params(axis="x", rotation=30)
    axes[1].legend()
    axes[1].grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_dir / "q4_nrr_and_churn.png", dpi=200)
    plt.close(fig)

    df_runs = try_query_df(conn, Q4_MONTHLY_RUNS_SQL)
    if not df_runs.empty:
        df_runs["month"] = df_runs["month"].astype(str)
        df_runs["unique_requests"] = pd.to_numeric(
            df_runs["unique_requests"], errors="coerce").fillna(0)
        merged = df.merge(df_runs[["month", "unique_requests"]], on="month", how="left")
        merged["unique_requests"] = merged["unique_requests"].fillna(0)

        fig, ax = plt.subplots(figsize=(11, 5))
        ax.bar(merged["month"], merged["ending_mrr"], color="tab:blue", alpha=0.7,
               label="Ending MRR (USD)")
        ax.set_ylabel("Ending MRR (USD)")
        ax.set_xlabel("Month")
        ax.set_title("Q4: Ending MRR vs Monthly Deduplicated Enrich Runs")

        ax2 = ax.twinx()
        ax2.plot(merged["month"], merged["unique_requests"], marker="o",
                 color="black", linewidth=2, label="Unique Enrich Requests")
        ax2.set_ylabel("Unique Enrich Requests")

        h1, l1 = ax.get_legend_handles_labels()
        h2, l2 = ax2.get_legend_handles_labels()
        ax.legend(h1 + h2, l1 + l2, loc="upper left")
        fig.tight_layout()
        fig.savefig(out_dir / "q4_mrr_vs_usage.png", dpi=200)
        plt.close(fig)


def build_q5_charts(conn, out_dir: Path) -> None:
    df_legacy = try_query_df(conn, Q5_PEOPLE_DEDUP_LEGACY_SQL)
    if not df_legacy.empty:
        plt.figure(figsize=(8, 4.5))
        x = range(len(df_legacy))
        plt.bar([i - 0.18 for i in x], df_legacy["mapped_records"],
                width=0.36, label="Mapped Records")
        plt.bar([i + 0.18 for i in x], df_legacy["unique_people_represented"],
                width=0.36, label="Unique People")
        plt.xticks(list(x), df_legacy["source"])
        plt.title("Q5: Records vs. Unique People by Source")
        plt.ylabel("Count")
        plt.legend()
        plt.tight_layout()
        plt.savefig(out_dir / "q5_people_dedup.png", dpi=200)
        plt.close()

    df_total = try_query_df(conn, Q5_UNIQUE_PEOPLE_SQL)
    df_combos_raw = try_query_df(conn, Q5_SOURCE_COMBOS_SQL)
    if df_total.empty or df_combos_raw.empty:
        print("Q5: no dim_people data; skipping Q5 charts.")
        return

    total_people = int(
        pd.to_numeric(df_total["unique_people"], errors="coerce").fillna(0).iloc[0]
    )

    def _combo(v):
        if isinstance(v, (list, tuple)):
            parts = [str(p) for p in v]
        elif isinstance(v, str):
            s = v.strip()
            if s.startswith("{") and s.endswith("}"):
                parts = [p.strip().strip('"') for p in s[1:-1].split(",") if p.strip()]
            else:
                parts = [p.strip() for p in s.split("+") if p.strip()]
        else:
            parts = []
        return "+".join(sorted(parts)) or "<none>"

    df_combos_raw["combination"] = df_combos_raw["sources_present"].apply(_combo)
    df_combos_raw["people"] = pd.to_numeric(df_combos_raw["people"], errors="coerce").fillna(0)
    df_combos = (
        df_combos_raw.groupby("combination", as_index=False)["people"]
        .sum().sort_values("people", ascending=False)
    )

    print(f"\nQ5 total unique people: {total_people}")
    print("Q5 source-combination breakdown:")
    for _, r in df_combos.iterrows():
        pct = 100.0 * r["people"] / total_people if total_people else 0
        print(f"  {r['combination']}: {int(r['people'])} people ({pct:.1f}%)")

    fig, ax = plt.subplots(figsize=(11, 5))
    bars = ax.bar(df_combos["combination"], df_combos["people"], color="tab:blue")
    for bar, val in zip(bars, df_combos["people"]):
        pct = 100.0 * val / total_people if total_people else 0
        ax.text(bar.get_x() + bar.get_width() / 2, val + max(total_people * 0.01, 1),
                f"{int(val)}\n({pct:.1f}%)", ha="center", va="bottom", fontsize=7)
    ax.set_title(f"Q5: Total Unique People = {total_people}\n"
                 "Source-combination breakdown (how many sources each person appears in)")
    ax.set_xlabel("Sources present")
    ax.set_ylabel("People")
    ax.tick_params(axis="x", rotation=30)
    fig.tight_layout()
    fig.savefig(out_dir / "q5_unique_people_summary.png", dpi=200)
    plt.close(fig)

    df_q = try_query_df(conn, Q5_FIELD_QUALITY_SQL)
    if not df_q.empty:
        for c in ["fill_rate", "validity_rate", "quality_score",
                  "total_records", "non_null_count", "valid_count"]:
            df_q[c] = pd.to_numeric(df_q[c], errors="coerce").fillna(0.0)
        df_q["source"] = df_q["source"].astype(str)
        df_q["field_name"] = df_q["field_name"].astype(str)

        trusted = (
            df_q.sort_values("quality_score", ascending=False)
            .groupby("field_name").head(1)
            .set_index("field_name")["source"].to_dict()
        )
        print("\nQ5 trusted source per field (highest quality_score = validity × fill):")
        for field, src in trusted.items():
            row = df_q[(df_q["field_name"] == field) & (df_q["source"] == src)].iloc[0]
            print(f"  {field}: {src} "
                  f"(fill {row['fill_rate'] * 100:.1f}%, valid {row['validity_rate'] * 100:.1f}%)")

        fig, axes = plt.subplots(1, 2, figsize=(14, 5))
        for ax, metric, title in [
            (axes[0], "fill_rate", "Fill rate (% non-null)"),
            (axes[1], "validity_rate", "Validity rate (% valid format)"),
        ]:
            piv = df_q.pivot(index="field_name", columns="source", values=metric).fillna(0.0) * 100
            piv.plot(kind="bar", ax=ax)
            ax.set_title(f"Q5: Per-Source Field {title}")
            ax.set_ylabel("%")
            ax.tick_params(axis="x", rotation=30)
            ax.legend(fontsize=8, title="source")
        fig.suptitle("Q5: Which source is reliable for which field?", fontsize=11)
        fig.tight_layout()
        fig.savefig(out_dir / "q5_source_field_quality.png", dpi=200)
        plt.close(fig)

    df_ag = try_query_df(conn, Q5_CROSS_AGREEMENT_SQL)
    if not df_ag.empty:
        df_ag["n_overlap"] = pd.to_numeric(df_ag["n_overlap"], errors="coerce").fillna(0)
        df_ag["n_agree"] = pd.to_numeric(df_ag["n_agree"], errors="coerce").fillna(0)
        df_ag["agreement_rate"] = pd.to_numeric(
            df_ag["agreement_rate"], errors="coerce") * 100
        df_ag["pair"] = df_ag["source_a"].astype(str) + " vs " + df_ag["source_b"].astype(str)

        fig, ax = plt.subplots(figsize=(12, 5))
        piv = df_ag.pivot_table(
            index="field_name", columns="pair", values="agreement_rate", aggfunc="mean"
        ).fillna(0.0)
        piv.plot(kind="bar", ax=ax)
        ax.set_title("Q5: Cross-Source Agreement (%) by field and source pair\n"
                     "(higher = sources agree when both have a value for the same person)")
        ax.set_ylabel("Agreement %")
        ax.tick_params(axis="x", rotation=30)
        ax.legend(fontsize=7, loc="upper right")
        fig.tight_layout()
        fig.savefig(out_dir / "q5_cross_source_agreement.png", dpi=200)
        plt.close(fig)

        print("\nQ5 cross-source agreement:")
        for _, r in df_ag.sort_values(["field_name", "pair"]).iterrows():
            print(f"  {r['field_name']} — {r['pair']}: "
                  f"{int(r['n_agree'])}/{int(r['n_overlap'])} = {r['agreement_rate']:.1f}%")


def build_q6_charts(conn, out_dir: Path) -> None:
    df = try_query_df(conn, Q6_CHANNELS_SQL)
    if df.empty:
        print("Q6: no marketing channel data; skipping Q6 charts.")
        return

    num_cols = [
        "signups", "paid_workspaces", "active_paid_workspaces", "churned_paid_workspaces",
        "signup_to_paid_pct", "paid_churn_pct", "paid_retention_pct",
        "cash_paid_usd", "refunds_usd", "net_cash_usd", "active_mrr_usd",
        "avg_mrr_per_active_paid_ws_usd", "ad_spend_usd", "clicks",
        "cpc_usd", "cost_per_signup_usd", "cac_usd",
        "roas_cash", "roas_arr", "payback_months",
    ]
    for c in num_cols:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")

    df["attribution_model"] = df["attribution_model"].astype(str)
    df["channel"] = df["channel"].astype(str)

    ft = df[df["attribution_model"] == "first_touch"].copy()
    lt = df[df["attribution_model"] == "last_touch"].copy()

    print("\n=== Q6 channel economics (first-touch attribution) ===")
    for _, r in ft.sort_values("ad_spend_usd", ascending=False, na_position="last").iterrows():
        spend = r["ad_spend_usd"] if pd.notna(r["ad_spend_usd"]) else 0
        if spend == 0 and (r["paid_workspaces"] if pd.notna(r["paid_workspaces"]) else 0) == 0:
            continue
        roas = r["roas_cash"] if pd.notna(r["roas_cash"]) else 0
        pb = r["payback_months"] if pd.notna(r["payback_months"]) else None
        print(
            f"  {r['channel']}: spend=${spend:,.0f} | signups={int(r['signups'] or 0)} | "
            f"paid={int(r['paid_workspaces'] or 0)} | active={int(r['active_paid_workspaces'] or 0)} | "
            f"churned={int(r['churned_paid_workspaces'] or 0)} | "
            f"cash=${r['cash_paid_usd'] or 0:,.0f} | MRR=${r['active_mrr_usd'] or 0:,.0f} | "
            f"CAC=${r['cac_usd'] or 0:,.0f} | ROAS(cash)={roas:.2f} | "
            f"payback={pb if pb is not None else 'n/a'} mo"
        )

    ft_spend = ft[ft["ad_spend_usd"].fillna(0) > 0].sort_values("ad_spend_usd", ascending=False)
    if not ft_spend.empty:
        fig, axes = plt.subplots(1, 2, figsize=(14, 5))
        x = list(range(len(ft_spend)))
        w = 0.38
        axes[0].bar([i - w / 2 for i in x], ft_spend["ad_spend_usd"], width=w,
                    label="Ad spend (USD)", color="tab:red")
        axes[0].bar([i + w / 2 for i in x], ft_spend["cash_paid_usd"], width=w,
                    label="Cash paid (USD)", color="tab:green")
        axes[0].set_xticks(x)
        axes[0].set_xticklabels(ft_spend["channel"], rotation=30)
        axes[0].set_ylabel("USD")
        axes[0].set_title("Q6: Ad Spend vs Cash Paid (first-touch)")
        axes[0].legend()
        axes[0].grid(axis="y", alpha=0.3)

        roas_vals = ft_spend["roas_cash"].fillna(0)
        colors = ["#27ae60" if v >= 1 else "#c0392b" for v in roas_vals]
        bars = axes[1].bar(ft_spend["channel"], roas_vals, color=colors)
        axes[1].axhline(1.0, color="black", linestyle="--", linewidth=1, label="Break-even (1.0)")
        for bar, val in zip(bars, roas_vals):
            axes[1].text(bar.get_x() + bar.get_width() / 2,
                         val + max(roas_vals.max() * 0.02, 0.02),
                         f"{val:.2f}x", ha="center", va="bottom", fontsize=8, fontweight="bold")
        axes[1].set_ylabel("ROAS (net cash paid / ad spend)")
        axes[1].set_title("Q6: Lifetime ROAS by Channel (first-touch)")
        axes[1].legend()
        axes[1].grid(axis="y", alpha=0.3)
        axes[1].tick_params(axis="x", rotation=30)
        fig.tight_layout()
        fig.savefig(out_dir / "q6_channel_economics.png", dpi=200)
        plt.close(fig)

    ft_active = ft[ft["signups"].fillna(0) > 0].sort_values("signups", ascending=False)
    if not ft_active.empty:
        fig, axes = plt.subplots(1, 2, figsize=(14, 5))
        x = list(range(len(ft_active)))
        w = 0.28
        axes[0].bar([i - w for i in x], ft_active["signups"], width=w,
                    label="Signups", color="tab:blue")
        axes[0].bar(x, ft_active["paid_workspaces"], width=w,
                    label="Paid workspaces", color="tab:orange")
        axes[0].bar([i + w for i in x], ft_active["active_paid_workspaces"], width=w,
                    label="Active paid", color="tab:green")
        axes[0].set_xticks(x)
        axes[0].set_xticklabels(ft_active["channel"], rotation=30)
        axes[0].set_ylabel("Count")
        axes[0].set_title("Q6: Funnel by Channel (first-touch)")
        axes[0].legend(fontsize=8)
        axes[0].grid(axis="y", alpha=0.3)

        conv = ft_active["signup_to_paid_pct"].fillna(0)
        ret = ft_active["paid_retention_pct"].fillna(0)
        axes[1].bar([i - w / 2 for i in x], conv, width=w,
                    label="Signup→Paid %", color="tab:purple")
        axes[1].bar([i + w / 2 for i in x], ret, width=w,
                    label="Paid Retention %", color="tab:cyan")
        for i, (c, r) in enumerate(zip(conv, ret)):
            axes[1].text(i - w / 2, c + 1, f"{c:.0f}%", ha="center", fontsize=7)
            axes[1].text(i + w / 2, r + 1, f"{r:.0f}%", ha="center", fontsize=7)
        axes[1].set_xticks(x)
        axes[1].set_xticklabels(ft_active["channel"], rotation=30)
        axes[1].set_ylabel("%")
        axes[1].set_title("Q6: Signup→Paid Conversion & Paid Retention")
        axes[1].legend(fontsize=8)
        axes[1].grid(axis="y", alpha=0.3)
        fig.tight_layout()
        fig.savefig(out_dir / "q6_channel_funnel.png", dpi=200)
        plt.close(fig)

    ft_paid = ft[(ft["ad_spend_usd"].fillna(0) > 0) & (ft["paid_workspaces"].fillna(0) > 0)]
    ft_paid = ft_paid.sort_values("cac_usd", ascending=False)
    if not ft_paid.empty:
        fig, axes = plt.subplots(1, 2, figsize=(14, 5))
        cac_vals = ft_paid["cac_usd"].fillna(0)
        bars = axes[0].bar(ft_paid["channel"], cac_vals, color="tab:blue")
        for bar, val in zip(bars, cac_vals):
            axes[0].text(bar.get_x() + bar.get_width() / 2,
                         val + max(cac_vals.max() * 0.02, 1),
                         f"${val:,.0f}", ha="center", va="bottom",
                         fontsize=8, fontweight="bold")
        axes[0].set_ylabel("USD per paid workspace")
        axes[0].set_title("Q6: CAC by Channel (first-touch)")
        axes[0].tick_params(axis="x", rotation=30)
        axes[0].grid(axis="y", alpha=0.3)

        valid_pb = ft_paid[ft_paid["payback_months"].notna()]
        if not valid_pb.empty:
            pb_vals = valid_pb["payback_months"].fillna(0)
            bars = axes[1].bar(valid_pb["channel"], pb_vals, color="tab:orange")
            axes[1].axhline(12, color="red", linestyle="--", linewidth=1,
                            label="12-month threshold")
            for bar, val in zip(bars, pb_vals):
                axes[1].text(bar.get_x() + bar.get_width() / 2,
                             val + max(pb_vals.max() * 0.02, 0.3),
                             f"{val:.1f}", ha="center", va="bottom",
                             fontsize=8, fontweight="bold")
            axes[1].set_ylabel("Months to pay back CAC")
            axes[1].set_title("Q6: CAC Payback Period (first-touch)")
            axes[1].legend()
            axes[1].tick_params(axis="x", rotation=30)
            axes[1].grid(axis="y", alpha=0.3)
        fig.tight_layout()
        fig.savefig(out_dir / "q6_channel_cac_payback.png", dpi=200)
        plt.close(fig)

    if not lt.empty:
        piv_paid = df.pivot_table(index="channel", columns="attribution_model",
                                  values="paid_workspaces", aggfunc="sum").fillna(0)
        piv_mrr = df.pivot_table(index="channel", columns="attribution_model",
                                 values="active_mrr_usd", aggfunc="sum").fillna(0)
        if "first_touch" in piv_paid.columns:
            piv_paid = piv_paid.sort_values("first_touch", ascending=False)
            piv_mrr = piv_mrr.reindex(piv_paid.index)

        fig, axes = plt.subplots(1, 2, figsize=(15, 5))
        cols_paid = [c for c in ["first_touch", "last_touch"] if c in piv_paid.columns]
        if cols_paid:
            piv_paid[cols_paid].plot(kind="bar", ax=axes[0],
                                     color=["tab:blue", "tab:orange"][:len(cols_paid)])
        axes[0].set_title("Q6: Paid Workspaces — First vs Last Touch")
        axes[0].set_ylabel("Paid workspaces")
        axes[0].tick_params(axis="x", rotation=30)
        axes[0].legend(fontsize=8)
        axes[0].grid(axis="y", alpha=0.3)

        cols_mrr = [c for c in ["first_touch", "last_touch"] if c in piv_mrr.columns]
        if cols_mrr:
            piv_mrr[cols_mrr].plot(kind="bar", ax=axes[1],
                                   color=["tab:blue", "tab:orange"][:len(cols_mrr)])
        axes[1].set_title("Q6: Active MRR — First vs Last Touch")
        axes[1].set_ylabel("Active MRR (USD)")
        axes[1].tick_params(axis="x", rotation=30)
        axes[1].legend(fontsize=8)
        axes[1].grid(axis="y", alpha=0.3)
        fig.tight_layout()
        fig.savefig(out_dir / "q6_attribution_comparison.png", dpi=200)
        plt.close(fig)

    ft_ret = ft[ft["paid_workspaces"].fillna(0) > 0].sort_values(
        "paid_workspaces", ascending=False)
    if not ft_ret.empty:
        fig, ax = plt.subplots(figsize=(11, 5))
        x = list(range(len(ft_ret)))
        active = ft_ret["active_paid_workspaces"].fillna(0)
        churned = ft_ret["churned_paid_workspaces"].fillna(0)
        ax.bar(x, active, width=0.6, label="Active paid", color="tab:green")
        ax.bar(x, churned, bottom=active, width=0.6, label="Churned paid", color="tab:red")
        for i, (a, c) in enumerate(zip(active, churned)):
            total = a + c
            if total > 0:
                ax.text(i, total + 0.15, f"{int(a)}/{int(total)} active",
                        ha="center", fontsize=8, fontweight="bold")
        ax.set_xticks(x)
        ax.set_xticklabels(ft_ret["channel"], rotation=30)
        ax.set_ylabel("Paid workspaces")
        ax.set_title("Q6: Paid Customer Retention by Channel (first-touch)")
        ax.legend()
        ax.grid(axis="y", alpha=0.3)
        fig.tight_layout()
        fig.savefig(out_dir / "q6_channel_retention.png", dpi=200)
        plt.close(fig)


# ---------------------------------------------------------------------------
# Q7: RevOps — MRR snapshot, movement, concentration, churn, dunning, scorecard
# ---------------------------------------------------------------------------
def build_q7_charts(conn, out_dir: Path) -> None:
    df_mrr = try_query_df(conn, Q7_ACTIVE_MRR_SQL)
    df_leak = try_query_df(conn, Q7_INVOICE_LEAKAGE_SQL)
    df_conc = try_query_df(conn, Q7_MRR_CONCENTRATION_SQL)
    df_churn = try_query_df(conn, Q7_CHURN_ANALYSIS_SQL)
    df_dunning = try_query_df(conn, Q7_DUNNING_SQL)
    df_snap = try_query_df(conn, Q7_SNAPSHOT_SQL)

    # ------------- console summary -------------
    print("\n=== Q7 RevOps snapshot ===")
    if not df_snap.empty:
        s = df_snap.iloc[0]
        print(f"  Current active MRR:       ${float(s['total_mrr'] or 0):,.2f}")
        print(f"  Active paid logos:        {int(s['active_paid_logos'] or 0)}")
        print(f"  Scale concentration:      {float(s['scale_mrr_pct'] or 0):.1f}% of MRR, "
              f"{int(s['scale_logos'] or 0)} logos ({float(s['scale_logo_pct'] or 0):.1f}% of logos)")
        print(f"  Top 5 customers:          {float(s['top5_mrr_pct'] or 0):.1f}% of MRR")
        print(f"  Real leakage (failed+ref):${float(s['real_leakage_usd'] or 0):,.2f}")
        print(f"  Billing noise (void):     ${float(s['billing_noise_usd'] or 0):,.2f} (NOT lost revenue)")
        print(f"  Nov churn:                {int(s['churned_logos_nov'] or 0)} logos, "
              f"${float(s['churn_mrr_nov'] or 0):,.2f} MRR lost "
              f"({float(s['nov_churn_pct_of_start_mrr'] or 0):.1f}% of Nov start MRR)")

    if not df_dunning.empty:
        print("\n=== Q7 Dunning watchlist (failed invoices) ===")
        for _, r in df_dunning.head(15).iterrows():
            print(f"  {r['workspace_id']}: ${float(r['total_failed_usd'] or 0):,.0f} across "
                  f"{int(r['failed_invoice_count'] or 0)} failed inv | "
                  f"status={r['dunning_status']} | action: {r['recommended_action']}")

    if not df_churn.empty:
        print("\n=== Q7 Churn by month ===")
        for _, r in df_churn.iterrows():
            print(f"  {r['churn_month']}: {int(r['churned_logos'] or 0)} logos, "
                  f"${float(r['mrr_lost'] or 0):,.2f} MRR lost")

    # ------------- Chart 1: current MRR + leakage (3-bucket) -------------
    if not df_mrr.empty or not df_leak.empty:
        fig, axes = plt.subplots(1, 2, figsize=(13, 4.8))

        if not df_mrr.empty:
            df_mrr["mrr_usd"] = pd.to_numeric(df_mrr["mrr_usd"], errors="coerce").fillna(0.0)
            bars = axes[0].bar(df_mrr["plan"].astype(str).str.title(), df_mrr["mrr_usd"],
                               color="tab:blue")
            axes[0].set_title("Q7: Current Active MRR by Plan ($/mo)")
            axes[0].set_ylabel("MRR (USD)")
            for i, val in enumerate(df_mrr["mrr_usd"]):
                axes[0].text(i, val + 120, f"${val:,.0f}", ha="center",
                             fontweight="bold", fontsize=8)
            axes[0].grid(axis="y", alpha=0.3)

        if not df_leak.empty:
            df_leak["total_amount_usd"] = pd.to_numeric(
                df_leak["total_amount_usd"], errors="coerce").fillna(0.0)
            df_l = df_leak[df_leak["status"] != "paid"].copy()
            color_map = {"real_leakage": "#c0392b", "billing_noise": "#95a5a6", "other": "#7f8c8d"}
            colors = [color_map.get(str(b), "tab:gray") for b in df_l["leakage_bucket"]]
            bars = axes[1].bar(df_l["status"].astype(str).str.title(),
                               df_l["total_amount_usd"], color=colors)
            for bar, val in zip(bars, df_l["total_amount_usd"]):
                axes[1].text(bar.get_x() + bar.get_width() / 2, val + 40,
                             f"${val:,.0f}", ha="center", fontweight="bold", fontsize=8)
            axes[1].set_title("Q7: Non-Paid Invoice Leakage by Status\n"
                              "(red=real leakage, gray=billing noise, not lost revenue)")
            axes[1].set_ylabel("USD")
            axes[1].grid(axis="y", alpha=0.3)

        fig.tight_layout()
        fig.savefig(out_dir / "q7_mrr_and_leakage.png", dpi=200)
        plt.close(fig)

    # ------------- Chart 2: concentration -------------
    if not df_conc.empty:
        df_conc["mrr"] = pd.to_numeric(df_conc["mrr"], errors="coerce").fillna(0.0)
        df_conc["pct_of_total"] = pd.to_numeric(
            df_conc["pct_of_total"], errors="coerce").fillna(0.0)
        top15 = df_conc.head(15).copy()

        fig, axes = plt.subplots(1, 2, figsize=(14, 5))

        colors = ["#c0392b" if p >= 5 else "tab:blue" for p in top15["pct_of_total"]]
        bars = axes[0].bar(range(len(top15)), top15["mrr"], color=colors)
        axes[0].set_xticks(range(len(top15)))
        axes[0].set_xticklabels(top15["workspace_id"].astype(str), rotation=45)
        axes[0].set_ylabel("Monthly MRR (USD)")
        top5_pct = df_conc.head(5)["pct_of_total"].sum()
        axes[0].set_title(f"Q7: Top 15 Customers by MRR\n"
                          f"(top 5 = {top5_pct:.1f}% of total MRR)")
        for i, (val, pct) in enumerate(zip(top15["mrr"], top15["pct_of_total"])):
            axes[0].text(i, val + 20, f"{pct:.1f}%", ha="center", fontsize=7)
        axes[0].grid(axis="y", alpha=0.3)

        plan_pivot = df_conc.groupby("plan")["mrr"].sum().sort_values(ascending=False)
        if not plan_pivot.empty:
            axes[1].pie(plan_pivot.values,
                        labels=plan_pivot.index.astype(str).str.title(),
                        autopct="%1.1f%%", startangle=90)
            axes[1].set_title("Q7: MRR Concentration by Plan")

        fig.tight_layout()
        fig.savefig(out_dir / "q7_mrr_concentration.png", dpi=200)
        plt.close(fig)

    # ------------- Chart 3: churn by plan over time -------------
    if not df_churn.empty:
        df_churn["mrr_lost"] = pd.to_numeric(df_churn["mrr_lost"], errors="coerce").fillna(0.0)
        for col in ["scale_mrr_lost", "growth_mrr_lost", "starter_mrr_lost",
                    "scale_churned", "growth_churned", "starter_churned"]:
            df_churn[col] = pd.to_numeric(df_churn[col], errors="coerce").fillna(0.0)

        fig, axes = plt.subplots(1, 2, figsize=(13, 4.8))
        x = range(len(df_churn))

        bottom = [0.0] * len(df_churn)
        for col, label, color in [
            ("scale_mrr_lost", "Scale", "tab:red"),
            ("growth_mrr_lost", "Growth", "tab:orange"),
            ("starter_mrr_lost", "Starter", "tab:gray"),
        ]:
            vals = df_churn[col].tolist()
            axes[0].bar(x, vals, bottom=bottom, label=label, color=color)
            bottom = [b + v for b, v in zip(bottom, vals)]
        axes[0].set_xticks(list(x))
        axes[0].set_xticklabels(df_churn["churn_month"].astype(str))
        axes[0].set_ylabel("MRR lost (USD)")
        axes[0].set_title("Q7: MRR Lost to Churn by Plan")
        axes[0].legend()
        axes[0].grid(axis="y", alpha=0.3)

        s1 = df_churn["scale_churned"].tolist()
        g1 = df_churn["growth_churned"].tolist()
        st1 = df_churn["starter_churned"].tolist()
        axes[1].bar(x, s1, label="Scale", color="tab:red")
        axes[1].bar(x, g1, bottom=s1, label="Growth", color="tab:orange")
        axes[1].bar(x, st1, bottom=[a + b for a, b in zip(s1, g1)],
                    label="Starter", color="tab:gray")
        axes[1].set_xticks(list(x))
        axes[1].set_xticklabels(df_churn["churn_month"].astype(str))
        axes[1].set_ylabel("Logos churned")
        axes[1].set_title("Q7: Churned Logos by Plan")
        axes[1].legend()
        axes[1].grid(axis="y", alpha=0.3)

        fig.tight_layout()
        fig.savefig(out_dir / "q7_churn_by_plan.png", dpi=200)
        plt.close(fig)

    # ------------- Chart 4: dunning watchlist -------------
    if not df_dunning.empty:
        df_dunning["total_failed_usd"] = pd.to_numeric(
            df_dunning["total_failed_usd"], errors="coerce").fillna(0.0)
        df_dunning["failed_invoice_count"] = pd.to_numeric(
            df_dunning["failed_invoice_count"], errors="coerce").fillna(0)
        top15 = df_dunning.head(15).copy()

        color_map = {
            "already_churned": "#95a5a6",
            "dunning_active": "#c0392b",
            "recovered_then_risk": "#e67e22",
        }
        bar_colors = [color_map.get(str(s), "tab:blue") for s in top15["dunning_status"]]

        fig, ax = plt.subplots(figsize=(12, 5))
        bars = ax.bar(top15["workspace_id"].astype(str), top15["total_failed_usd"],
                      color=bar_colors)
        for bar, (_, row) in zip(bars, top15.iterrows()):
            ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 20,
                    f"${row['total_failed_usd']:,.0f}\n({int(row['failed_invoice_count'])} failed)",
                    ha="center", fontsize=7)
        legend_elems = [
            Patch(facecolor="#c0392b", label="Active & dunning (URGENT)"),
            Patch(facecolor="#e67e22", label="Recovered but at risk"),
            Patch(facecolor="#95a5a6", label="Already churned (no action)"),
        ]
        ax.legend(handles=legend_elems, loc="upper right")
        ax.set_xticks(range(len(top15)))
        ax.set_xticklabels(top15["workspace_id"].astype(str), rotation=45)
        ax.set_ylabel("Total failed invoices (USD)")
        ax.set_title("Q7: Dunning Watchlist — Failed Payments to Recover")
        ax.grid(axis="y", alpha=0.3)

        fig.tight_layout()
        fig.savefig(out_dir / "q7_dunning_watchlist.png", dpi=200)
        plt.close(fig)

    # ------------- Chart 5: RevOps scorecard (one-pager) -------------
    if not df_snap.empty:
        s = df_snap.iloc[0]
        fig, axes = plt.subplots(2, 2, figsize=(12, 8))

        axes[0, 0].text(0.5, 0.55, f"${float(s['total_mrr'] or 0):,.0f}",
                        ha="center", va="center", fontsize=40, fontweight="bold")
        axes[0, 0].text(0.5, 0.28,
                        f"Active MRR  |  {int(s['active_paid_logos'] or 0)} paid logos",
                        ha="center", va="center", fontsize=12)
        axes[0, 0].set_title("Current MRR", fontsize=12, fontweight="bold")
        axes[0, 0].axis("off")

        scale_mrr_pct = float(s["scale_mrr_pct"] or 0)
        top5_pct = float(s["top5_mrr_pct"] or 0)
        axes[0, 1].bar(["Scale\nplan %", "Top 5\ncustomers %"],
                       [scale_mrr_pct, top5_pct],
                       color=["tab:orange", "tab:red"])
        axes[0, 1].set_ylim(0, 100)
        axes[0, 1].set_ylabel("% of MRR")
        axes[0, 1].set_title("Concentration Risk")
        for i, v in enumerate([scale_mrr_pct, top5_pct]):
            axes[0, 1].text(i, v + 2, f"{v:.1f}%", ha="center", fontweight="bold")
        axes[0, 1].grid(axis="y", alpha=0.3)

        real_leak = float(s["real_leakage_usd"] or 0)
        noise = float(s["billing_noise_usd"] or 0)
        axes[1, 0].bar(["Real leakage\n(failed+refunded)", "Billing noise\n(void)"],
                       [real_leak, noise], color=["tab:red", "tab:gray"])
        axes[1, 0].set_ylabel("USD")
        axes[1, 0].set_title("Invoice Leakage")
        for i, v in enumerate([real_leak, noise]):
            axes[1, 0].text(i, v + 40, f"${v:,.0f}", ha="center", fontweight="bold")
        axes[1, 0].grid(axis="y", alpha=0.3)

        nov_churn = float(s["churn_mrr_nov"] or 0)
        nov_logos = int(s["churned_logos_nov"] or 0)
        nov_pct = float(s["nov_churn_pct_of_start_mrr"] or 0)
        axes[1, 1].bar(["Nov churned\nlogos", "Nov MRR lost\n(% of start)"],
                       [nov_logos, nov_pct], color=["tab:red", "tab:red"])
        axes[1, 1].set_ylabel("Count / %")
        axes[1, 1].set_title(f"November Churn\n${nov_churn:,.0f} MRR lost")
        axes[1, 1].text(0, nov_logos + 1, f"{nov_logos}", ha="center", fontweight="bold")
        axes[1, 1].text(1, nov_pct + 1, f"{nov_pct:.1f}%", ha="center", fontweight="bold")
        axes[1, 1].grid(axis="y", alpha=0.3)

        fig.suptitle("Q7: RevOps Scorecard", fontsize=14, fontweight="bold")
        fig.tight_layout()
        fig.savefig(out_dir / "q7_revops_scorecard.png", dpi=200)
        plt.close(fig)


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    db_url = os.getenv("DATABASE_URL", DEFAULT_URL)

    with psycopg.connect(db_url) as conn:
        grain = try_query_df(
            conn,
            """
            SELECT run_date, COUNT(*) AS n
            FROM analytics.vw_q1_enrichment_speed
            GROUP BY run_date
            HAVING COUNT(*) > 1
            LIMIT 1
            """,
        )

        if not grain.empty:
            print("Q1: analytics.vw_q1_enrichment_speed has multiple rows per run_date; "
                  "computing percentiles directly from raw.enrich_runs.")
            df_q1 = try_query_df(conn, Q1_FALLBACK_SQL)
        else:
            df_q1 = try_query_df(
                conn,
                """
                SELECT run_date,
                       p50_duration_sec AS p50_sec,
                       p95_duration_sec AS p95_sec
                FROM analytics.vw_q1_enrichment_speed
                ORDER BY run_date
                """,
            )
            if df_q1.empty:
                print("Q1: view query returned no rows; falling back to raw.enrich_runs.")
                df_q1 = try_query_df(conn, Q1_FALLBACK_SQL)

        if not df_q1.empty:
            df_q1["run_date"] = pd.to_datetime(df_q1["run_date"])
            df_q1["p50_sec"] = pd.to_numeric(df_q1["p50_sec"], errors="coerce")
            df_q1["p95_sec"] = pd.to_numeric(df_q1["p95_sec"], errors="coerce")
            df_q1 = df_q1.dropna(subset=["run_date", "p50_sec", "p95_sec"]).sort_values("run_date")

            if "n_runs" not in df_q1.columns:
                df_n = try_query_df(conn, Q1_N_RUNS_SQL)
                if not df_n.empty:
                    df_n["run_date"] = pd.to_datetime(df_n["run_date"])
                    df_n["n_runs"] = pd.to_numeric(df_n["n_runs"], errors="coerce")
                    df_q1 = df_q1.merge(df_n[["run_date", "n_runs"]], on="run_date", how="left")

            if not df_q1.empty:
                df_q1["p95_roll7"] = df_q1["p95_sec"].rolling(window=7, min_periods=1).mean()

                fig, ax = plt.subplots(figsize=(10, 4.5))
                ax.plot(df_q1["run_date"], df_q1["p50_sec"],
                        label="p50 execution (s)", color="tab:blue")
                ax.plot(df_q1["run_date"], df_q1["p95_sec"],
                        label="p95 execution (s)", color="tab:orange", alpha=0.55)
                ax.plot(df_q1["run_date"], df_q1["p95_roll7"],
                        label="p95 7-day rolling mean (s)",
                        color="tab:orange", linestyle="--", linewidth=2)
                ax.set_title("Q1: Daily Enrichment Execution Duration (p50 vs p95)")
                ax.set_xlabel("Date")
                ax.set_ylabel("Execution Duration (s)")

                handles, labels = ax.get_legend_handles_labels()
                if "n_runs" in df_q1.columns and df_q1["n_runs"].notna().any():
                    ax2 = ax.twinx()
                    ax2.bar(df_q1["run_date"], df_q1["n_runs"].fillna(0),
                            width=1.0, alpha=0.12, color="gray",
                            label="Completed runs (n)")
                    ax2.set_ylabel("Completed Runs (n)")
                    max_n = df_q1["n_runs"].max()
                    ax2.set_ylim(0, max(float(max_n) * 4 if pd.notna(max_n) else 1, 1))
                    h2, l2 = ax2.get_legend_handles_labels()
                    handles += h2
                    labels += l2
                ax.legend(handles, labels, loc="upper left")
                fig.tight_layout()
                fig.savefig(OUT_DIR / "q1_enrichment_speed.png", dpi=200)
                plt.close(fig)

        df_q1b = try_query_df(conn, Q1B_LATENCY_SQL)
        if not df_q1b.empty:
            df_q1b["run_date"] = pd.to_datetime(df_q1b["run_date"])
            for col in ["exec_p50", "exec_p95", "queue_p50",
                        "queue_p95", "e2e_p50", "e2e_p95"]:
                df_q1b[col] = pd.to_numeric(df_q1b[col], errors="coerce")
            df_q1b = df_q1b.dropna(subset=["run_date"]).sort_values("run_date")

            if not df_q1b.empty:
                fig, axes = plt.subplots(1, 2, figsize=(12, 4.6), sharex=True)
                for ax, suffix, title in [
                    (axes[0], "p50", "Q1b: Daily Latency p50"),
                    (axes[1], "p95", "Q1b: Daily Latency p95"),
                ]:
                    ax.plot(df_q1b["run_date"], df_q1b[f"exec_{suffix}"],
                            label="Execution", color="tab:blue")
                    ax.plot(df_q1b["run_date"], df_q1b[f"queue_{suffix}"],
                            label="Queue wait", color="tab:orange")
                    ax.plot(df_q1b["run_date"], df_q1b[f"e2e_{suffix}"],
                            label="End-to-end", color="tab:green")
                    ax.set_title(title)
                    ax.set_ylabel("Seconds")
                    ax.set_yscale("symlog", linthresh=1)
                    ax.legend()
                    ax.tick_params(axis="x", rotation=30)
                fig.tight_layout()
                fig.savefig(OUT_DIR / "q1b_enrichment_latency_breakdown.png", dpi=200)
                plt.close(fig)

        build_q2_charts(conn, OUT_DIR)
        build_q3_charts(conn, OUT_DIR)
        build_q4_charts(conn, OUT_DIR)
        build_q4b_charts(conn, OUT_DIR)
        build_q5_charts(conn, OUT_DIR)
        build_q6_charts(conn, OUT_DIR)
        build_q7_charts(conn, OUT_DIR)

    print("Charts written to", OUT_DIR.resolve())


if __name__ == "__main__":
    main()