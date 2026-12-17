import csv
import glob
import hashlib
import json
import os
from pathlib import Path
import pandas as pd
import psycopg

DEFAULT_URL = "postgresql://postgres:sada@localhost:5432/hyreflow"


def resolve_data_dir() -> Path:
    if Path("raw").exists():
        return Path("raw")
    return Path(".")


def resolve_file_path(data_dir: Path, nested_rel: str, flat_name: str) -> Path:
    nested_path = data_dir / nested_rel
    if nested_path.exists():
        return nested_path
    flat_path = data_dir / flat_name
    if flat_path.exists():
        return flat_path
    cwd_flat = Path(flat_name)
    if cwd_flat.exists():
        return cwd_flat
    return nested_path


def load_csv_to_raw(conn, csv_path: Path, table_name: str, columns: list[str]) -> int:
    if not csv_path.exists():
        return 0
    df = pd.read_csv(csv_path, dtype=str, keep_default_na=False)
    conn.execute(f"TRUNCATE TABLE raw.{table_name}")
    rows = [tuple(r.get(c, "") for c in columns) for r in df.to_dict(orient="records")]
    placeholders = ", ".join(["%s"] * len(columns))
    col_list = ", ".join(columns)
    with conn.cursor() as cur:
        cur.executemany(f"INSERT INTO raw.{table_name} ({col_list}) VALUES ({placeholders})", rows)
    return len(rows)


def load_jsonl_glob_to_raw(conn, pattern: str, table_name: str, include_file: bool = False) -> int:
    files = sorted(glob.glob(pattern))
    if not files:
        return 0
    conn.execute(f"TRUNCATE TABLE raw.{table_name}")
    rows = []
    for fp in files:
        with open(fp, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                obj = json.loads(line)
                if include_file:
                    rows.append((json.dumps(obj), Path(fp).name))
                else:
                    rows.append((json.dumps(obj),))
    with conn.cursor() as cur:
        if include_file:
            cur.executemany(
                f"INSERT INTO raw.{table_name} (payload, source_file) VALUES (%s::jsonb, %s)",
                rows,
            )
        else:
            cur.executemany(
                f"INSERT INTO raw.{table_name} (payload) VALUES (%s::jsonb)",
                rows,
            )
    return len(rows)


def rebuild_person_entities(conn, data_dir: Path) -> int:
    """Builds deterministic person_id clusters across vendor, crm, and scraped sources."""
    records = []

    def norm_email(v):
        return str(v).strip().lower() if v and str(v).strip() else None

    def norm_phone(v):
        if not v:
            return None
        digits = "".join(ch for ch in str(v) if ch.isdigit())
        return digits if len(digits) >= 7 else None

    def norm_linkedin(v):
        if not v:
            return None
        s = str(v).strip().lower().rstrip("/")
        return s.split("/")[-1] if "linkedin.com/in/" in s else s

    # 1. vendor_people.jsonl
    vendor_fp = resolve_file_path(data_dir, "people/vendor_people.jsonl", "vendor_people.jsonl")
    if vendor_fp.exists():
        with open(vendor_fp, "r", encoding="utf-8") as f:
            for idx, line in enumerate(f):
                if not line.strip():
                    continue
                d = json.loads(line)
                rec_id = str(d.get("id") or d.get("record_id") or d.get("person_id") or f"vendor_{idx}")
                records.append({
                    "source": "vendor",
                    "record_id": rec_id,
                    "email": norm_email(d.get("email") or d.get("work_email")),
                    "linkedin": norm_linkedin(d.get("linkedin") or d.get("linkedin_url")),
                    "phone": norm_phone(d.get("phone") or d.get("phone_number")),
                    "company": str(d.get("company") or d.get("company_name") or "").strip(),
                })

    # 2. crm_contacts.csv & scraped_profiles.csv
    for src, nested_rel, flat_name in [
        ("crm", "people/crm_contacts.csv", "crm_contacts.csv"),
        ("scraped", "people/scraped_profiles.csv", "scraped_profiles.csv"),
    ]:
        fp = resolve_file_path(data_dir, nested_rel, flat_name)
        if fp.exists():
            with open(fp, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for idx, d in enumerate(reader):
                    rec_id = str(
                        d.get("id")
                        or d.get("record_id")
                        or d.get("contact_id")
                        or d.get("profile_id")
                        or f"{src}_{idx}"
                    )
                    records.append({
                        "source": src,
                        "record_id": rec_id,
                        "email": norm_email(d.get("email") or d.get("work_email")),
                        "linkedin": norm_linkedin(d.get("linkedin") or d.get("linkedin_url")),
                        "phone": norm_phone(d.get("phone") or d.get("phone_number")),
                        "company": str(d.get("company") or d.get("company_name") or "").strip(),
                    })

    # Union-Find across shared identifiers (email, linkedin, phone)
    parent = {i: i for i in range(len(records))}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a, b):
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)

    for key_field in ("email", "linkedin", "phone"):
        seen = {}
        for i, r in enumerate(records):
            val = r[key_field]
            if val:
                if val in seen:
                    union(seen[val], i)
                else:
                    seen[val] = i

    clusters: dict[int, list[int]] = {}
    for i in range(len(records)):
        clusters.setdefault(find(i), []).append(i)

    conn.execute("TRUNCATE TABLE analytics.person_source_map")
    conn.execute("TRUNCATE TABLE analytics.dim_people")

    map_rows = []
    people_rows = []
    for members in clusters.values():
        member_keys = sorted(f"{records[m]['source']}:{records[m]['record_id']}" for m in members)
        person_id = "per_" + hashlib.sha256("|".join(member_keys).encode("utf-8")).hexdigest()[:12]

        srcs = sorted({records[m]["source"] for m in members})
        emails = [records[m]["email"] for m in members if records[m]["email"]]
        linkedins = [records[m]["linkedin"] for m in members if records[m]["linkedin"]]
        phones = [records[m]["phone"] for m in members if records[m]["phone"]]
        companies = [records[m]["company"] for m in members if records[m]["company"]]

        for m in members:
            map_rows.append((records[m]["source"], records[m]["record_id"], person_id))

        people_rows.append((
            person_id,
            srcs,
            len(members),
            emails[0] if emails else None,
            linkedins[0] if linkedins else None,
            phones[0] if phones else None,
            companies[0] if companies else None,
        ))

    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO analytics.person_source_map (source, record_id, person_id) VALUES (%s, %s, %s)",
            map_rows,
        )
        cur.executemany(
            """
            INSERT INTO analytics.dim_people
                (person_id, sources_present, record_count, email, linkedin_url, phone, company)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            people_rows,
        )

    return len(people_rows)


def main():
    db_url = os.getenv("DATABASE_URL", DEFAULT_URL)
    data_dir = resolve_data_dir()

    with psycopg.connect(db_url) as conn:
        with conn.transaction():
            conn.execute(Path("sql/01_schemas.sql").read_text(encoding="utf-8"))

            # Existing raw CSV tables (Q1-Q5)
            load_csv_to_raw(
                conn,
                resolve_file_path(data_dir, "workspaces.csv", "workspaces.csv"),
                "workspaces",
                ["workspace_id", "name", "plan", "byok", "created_at"],
            )
            load_csv_to_raw(
                conn,
                resolve_file_path(data_dir, "workspace_plan_history.csv", "workspace_plan_history.csv"),
                "workspace_plan_history",
                ["workspace_id", "plan", "effective_from"],
            )
            load_csv_to_raw(
                conn,
                resolve_file_path(data_dir, "users.csv", "users.csv"),
                "users",
                ["user_id", "workspace_id", "email", "created_at"],
            )
            load_csv_to_raw(
                conn,
                resolve_file_path(data_dir, "plans.csv", "plans.csv"),
                "plans",
                ["plan", "usd_per_credit"],
            )
            load_csv_to_raw(
                conn,
                resolve_file_path(data_dir, "provider_quotas.csv", "provider_quotas.csv"),
                "provider_quotas",
                ["provider", "month", "monthly_quota_calls"],
            )
            load_csv_to_raw(
                conn,
                resolve_file_path(data_dir, "enrich_runs.csv", "enrich_runs.csv"),
                "enrich_runs",
                [
                    "run_id", "workspace_id", "user_id", "source", "created_at",
                    "started_at", "finished_at", "heartbeat_at", "status",
                    "attempt", "requeue_count", "row_count", "request_json", "fingerprint",
                ],
            )
            load_csv_to_raw(
                conn,
                resolve_file_path(data_dir, "credit_ledger.csv", "credit_ledger.csv"),
                "credit_ledger",
                ["entry_id", "workspace_id", "run_id", "at", "kind", "credits"],
            )
            load_csv_to_raw(
                conn,
                resolve_file_path(data_dir, "product_events.csv", "product_events.csv"),
                "product_events",
                ["event_id", "workspace_id", "user_id", "event", "at"],
            )

            # Q6 & Q7 raw CSV tables (marketing & billing)
            load_csv_to_raw(
                conn,
                resolve_file_path(data_dir, "marketing/ad_spend.csv", "ad_spend.csv"),
                "ad_spend",
                ["date", "platform", "campaign", "currency", "spend", "clicks"],
            )
            load_csv_to_raw(
                conn,
                resolve_file_path(data_dir, "marketing/signup_attribution.csv", "signup_attribution.csv"),
                "signup_attribution",
                [
                    "workspace_id", "signup_at", "first_utm_source", "first_utm_medium",
                    "first_utm_campaign", "first_referrer", "last_utm_source",
                    "last_utm_medium", "last_utm_campaign", "landing_page",
                ],
            )
            load_csv_to_raw(
                conn,
                resolve_file_path(data_dir, "billing/subscriptions.csv", "subscriptions.csv"),
                "subscriptions",
                [
                    "subscription_id", "workspace_id", "plan", "billing_period",
                    "price_usd", "started_at", "ended_at", "end_reason",
                ],
            )
            load_csv_to_raw(
                conn,
                resolve_file_path(data_dir, "billing/invoices.csv", "invoices.csv"),
                "invoices",
                [
                    "invoice_id", "workspace_id", "subscription_id", "issued_at",
                    "period_start", "period_end", "amount", "currency", "status",
                ],
            )

            # JSONL raw tables
            provider_pattern = str(data_dir / "provider_calls" / "*.jsonl")
            if not glob.glob(provider_pattern) and glob.glob("2026-*.jsonl"):
                provider_pattern = "2026-*.jsonl"
            load_jsonl_glob_to_raw(conn, provider_pattern, "provider_calls", include_file=True)

            vendor_fp = resolve_file_path(data_dir, "people/vendor_people.jsonl", "vendor_people.jsonl")
            load_jsonl_glob_to_raw(conn, str(vendor_fp), "vendor_people", include_file=False)

            conn.execute(Path("sql/02_clean_and_audit.sql").read_text(encoding="utf-8"))
            conn.execute(Path("sql/03_analytics_marts.sql").read_text(encoding="utf-8"))
            unique_people = rebuild_person_entities(conn, data_dir)

            audit_rows = conn.execute(
                "SELECT issue_code, table_name, rows_affected FROM clean.cleaning_audit_log ORDER BY audit_id"
            ).fetchall()

    print("Rebuild complete. Unique people:", unique_people)
    for code, tbl, cnt in audit_rows:
        print(f"  [{code}] {tbl}: {cnt} rows")


if __name__ == "__main__":
    main()