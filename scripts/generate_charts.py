import os
from pathlib import Path
import matplotlib.pyplot as plt
import pandas as pd
import psycopg

DEFAULT_URL = "postgresql://postgres:sada@localhost:5432/hyreflow"
OUT_DIR = Path("outputs/charts")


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


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    db_url = os.getenv("DATABASE_URL", DEFAULT_URL)

    with psycopg.connect(db_url) as conn:
        # Q1: Daily p50 & p95 enrichment duration
        df_q1 = try_query_df(
            conn,
            """
            SELECT run_date,
                   PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY p50_duration_sec) AS p50_sec,
                   PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY p95_duration_sec) AS p95_sec
            FROM analytics.vw_q1_enrichment_speed
            GROUP BY run_date
            ORDER BY run_date
            """,
        )
        if not df_q1.empty:
            plt.figure(figsize=(10, 4.5))
            plt.plot(df_q1["run_date"], df_q1["p50_sec"], label="p50 Duration (s)")
            plt.plot(df_q1["run_date"], df_q1["p95_sec"], label="p95 Duration (s)")
            plt.title("Q1: Daily Enrichment Run Duration (p50 vs p95)")
            plt.xlabel("Date")
            plt.ylabel("Seconds")
            plt.legend()
            plt.tight_layout()
            plt.savefig(OUT_DIR / "q1_enrichment_speed.png", dpi=200)
            plt.close()

        # Q2: Quota % used by provider & month
        df_q2 = try_query_df(
            conn,
            """
            SELECT provider, month, quota_pct_used
            FROM analytics.vw_q2_provider_quota
            ORDER BY month, provider
            """,
        )
        if not df_q2.empty:
            df_q2["quota_pct_used"] = pd.to_numeric(df_q2["quota_pct_used"], errors="coerce")
            df_q2 = df_q2.dropna(subset=["month", "provider"])
            if not df_q2.empty:
                piv = (
                    df_q2.pivot(index="month", columns="provider", values="quota_pct_used")
                    .fillna(0.0)
                )
                piv.plot(kind="bar", figsize=(10, 4.5))
                plt.title("Q2: Provider Quota Used (%) by Month")
                plt.xlabel("Month")
                plt.ylabel("Quota Used (%)")
                plt.xticks(rotation=45)
                plt.tight_layout()
                plt.savefig(OUT_DIR / "q2_provider_quota.png", dpi=200)
                plt.close()

        # Q3: Top 15 workspaces by net charged credits
        df_q3 = try_query_df(
            conn,
            """
            SELECT workspace_id, plan, net_charged_credits, estimated_credit_revenue_usd
            FROM analytics.vw_q3_workspace_economics
            ORDER BY net_charged_credits DESC
            LIMIT 15
            """,
        )
        if not df_q3.empty:
            plt.figure(figsize=(10, 4.5))
            plt.bar(df_q3["workspace_id"], df_q3["net_charged_credits"])
            plt.title("Q3: Top 15 Workspaces by Net Charged Credits")
            plt.xlabel("Workspace")
            plt.ylabel("Net Charged Credits")
            plt.xticks(rotation=45)
            plt.tight_layout()
            plt.savefig(OUT_DIR / "q3_top_credit_workspaces.png", dpi=200)
            plt.close()

        # Q4: Weekly signups & enrich runs
        df_q4 = try_query_df(
            conn,
            """
            SELECT week_start, new_workspaces, enrich_runs
            FROM analytics.vw_q4_growth_weekly
            ORDER BY week_start
            """,
        )
        if not df_q4.empty:
            plt.figure(figsize=(10, 4.5))
            plt.bar(df_q4["week_start"].astype(str), df_q4["enrich_runs"], label="Enrich Runs")
            plt.plot(df_q4["week_start"].astype(str), df_q4["new_workspaces"], marker="o", color="black", label="New Workspaces")
            plt.title("Q4: Weekly Enrich Runs and New Workspaces")
            plt.xlabel("Week Start")
            plt.ylabel("Count")
            plt.xticks(rotation=45)
            plt.legend()
            plt.tight_layout()
            plt.savefig(OUT_DIR / "q4_weekly_growth.png", dpi=200)
            plt.close()

        # Q5: Mapped records & field completeness across merged people
        df_q5_src = try_query_df(
            conn,
            """
            SELECT source, mapped_records, unique_people_represented
            FROM analytics.vw_q5_people_dedup_summary
            """,
        )
        if not df_q5_src.empty:
            plt.figure(figsize=(8, 4.5))
            x = range(len(df_q5_src))
            plt.bar([i - 0.18 for i in x], df_q5_src["mapped_records"], width=0.36, label="Mapped Records")
            plt.bar([i + 0.18 for i in x], df_q5_src["unique_people_represented"], width=0.36, label="Unique People")
            plt.xticks(list(x), df_q5_src["source"])
            plt.title("Q5: Records vs. Unique People by Source")
            plt.ylabel("Count")
            plt.legend()
            plt.tight_layout()
            plt.savefig(OUT_DIR / "q5_people_dedup.png", dpi=200)
            plt.close()

        # Q6: Marketing channels - Ad Spend vs. Paid Revenue & CAC
        df_q6 = try_query_df(
            conn,
            """
            SELECT channel, signups, paid_workspaces, paid_revenue_usd, ad_spend_usd_est, cac_per_paid_ws_usd
            FROM analytics.vw_q6_marketing_channels
            ORDER BY paid_revenue_usd DESC
            """,
        )
        if not df_q6.empty:
            df_q6["paid_revenue_usd"] = pd.to_numeric(df_q6["paid_revenue_usd"], errors="coerce").fillna(0.0)
            df_q6["ad_spend_usd_est"] = pd.to_numeric(df_q6["ad_spend_usd_est"], errors="coerce").fillna(0.0)
            df_q6["cac_per_paid_ws_usd"] = pd.to_numeric(df_q6["cac_per_paid_ws_usd"], errors="coerce").fillna(0.0)

            fig, axes = plt.subplots(1, 2, figsize=(12, 4.6))
            x = range(len(df_q6))
            w = 0.36
            axes[0].bar([i - w / 2 for i in x], df_q6["ad_spend_usd_est"], width=w, label="Ad Spend (USD est.)")
            axes[0].bar([i + w / 2 for i in x], df_q6["paid_revenue_usd"], width=w, label="Paid Revenue (USD)")
            axes[0].set_xticks(list(x))
            axes[0].set_xticklabels(df_q6["channel"].astype(str).str.title(), rotation=25)
            axes[0].set_title("Q6: Ad Spend vs. Paid Revenue by Channel")
            axes[0].set_ylabel("USD")
            axes[0].legend()

            paid_ch = df_q6[df_q6["ad_spend_usd_est"] > 0]
            if not paid_ch.empty:
                axes[1].bar(paid_ch["channel"].astype(str).str.title(), paid_ch["cac_per_paid_ws_usd"])
                axes[1].set_title("Q6: CAC per Paid Workspace (Paid Channels)")
                axes[1].set_ylabel("USD per Paid Workspace")
                axes[1].tick_params(axis="x", rotation=25)
                for idx_bar, val in enumerate(paid_ch["cac_per_paid_ws_usd"]):
                    axes[1].text(idx_bar, val + 60, f"${val:,.0f}", ha="center", fontweight="bold", fontsize=8)

            plt.tight_layout()
            plt.savefig(OUT_DIR / "q6_marketing_channels.png", dpi=200)
            plt.close()

        # Q7: Active MRR by plan & Non-paid invoice leakage
        df_q7_mrr = try_query_df(
            conn,
            """
            SELECT plan, active_subscriptions, mrr_usd
            FROM analytics.vw_q7_active_mrr
            ORDER BY mrr_usd DESC
            """,
        )
        df_q7_leak = try_query_df(
            conn,
            """
            SELECT status, invoice_count, total_amount_usd
            FROM analytics.vw_q7_invoice_leakage
            WHERE status <> 'paid'
            ORDER BY total_amount_usd DESC
            """,
        )
        if not df_q7_mrr.empty or not df_q7_leak.empty:
            fig, axes = plt.subplots(1, 2, figsize=(12, 4.6))
            if not df_q7_mrr.empty:
                df_q7_mrr["mrr_usd"] = pd.to_numeric(df_q7_mrr["mrr_usd"], errors="coerce").fillna(0.0)
                axes[0].bar(df_q7_mrr["plan"].astype(str).str.title(), df_q7_mrr["mrr_usd"])
                axes[0].set_title("Q7: Current Active MRR by Plan ($/mo)")
                axes[0].set_ylabel("MRR (USD)")
                for idx_bar, val in enumerate(df_q7_mrr["mrr_usd"]):
                    axes[0].text(idx_bar, val + 120, f"${val:,.0f}", ha="center", fontweight="bold", fontsize=8)

            if not df_q7_leak.empty:
                df_q7_leak["total_amount_usd"] = pd.to_numeric(df_q7_leak["total_amount_usd"], errors="coerce").fillna(0.0)
                axes[1].bar(df_q7_leak["status"].astype(str).str.title(), df_q7_leak["total_amount_usd"])
                axes[1].set_title("Q7: Non-Paid Invoice Leakage by Status")
                axes[1].set_ylabel("USD")
                for idx_bar, val in enumerate(df_q7_leak["total_amount_usd"]):
                    axes[1].text(idx_bar, val + 40, f"${val:,.0f}", ha="center", fontweight="bold", fontsize=8)

            plt.tight_layout()
            plt.savefig(OUT_DIR / "q7_mrr_and_leakage.png", dpi=200)
            plt.close()

    print("Charts written to", OUT_DIR.resolve())


if __name__ == "__main__":
    main()