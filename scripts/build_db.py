import csv
import glob
import hashlib
import json
import os
import re
import unicodedata
from pathlib import Path
import pandas as pd
import psycopg

DEFAULT_URL = "postgresql://postgres:sada@localhost:5432/hyreflow"

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
PLACEHOLDER_VALUES = {
    "n/a", "na", "n.a.", "null", "none", "nil", "-", "--", "nan", "unknown", "?",
}

CITY_ALIASES = {
    "münchen": "munich",
    "munchen": "munich",
    "muenchen": "munich",
    "munich": "munich",
    "london": "london",
    "london, uk": "london",
    "london, united kingdom": "london",
    "berlin": "berlin",
    "berlin, germany": "berlin",
    "dubai": "dubai",
    "dubai, uae": "dubai",
    "abu dhabi": "abu dhabi",
    "bangalore": "bangalore",
    "bengaluru": "bangalore",
    "blr": "bangalore",
    "riyadh": "riyadh",
    "new york": "new york",
    "new york city": "new york",
    "nyc": "new york",
}


def _strip_accents(s: str) -> str:
    return "".join(
        ch for ch in unicodedata.normalize("NFKD", s)
        if not unicodedata.combining(ch)
    )


def _clean_text(v):
    if v is None:
        return None
    s = str(v).strip()
    if not s or s.lower() in PLACEHOLDER_VALUES:
        return None
    return s


def _norm_key(v):
    """Lowercase, strip accents, collapse whitespace/punctuation for matching."""
    s = _clean_text(v)
    if not s:
        return None
    s = _strip_accents(s).lower()
    s = re.sub(r"[^a-z0-9\s]", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s or None


def _norm_email(v):
    v = _clean_text(v)
    return v.lower() if v else None


def _norm_phone(v):
    v = _clean_text(v)
    if not v:
        return None
    digits = "".join(ch for ch in str(v) if ch.isdigit())
    return digits if 7 <= len(digits) <= 15 else None


def _norm_linkedin(v):
    v = _clean_text(v)
    if not v:
        return None
    s = v.lower().rstrip("/")
    if "linkedin.com/in/" in s:
        return s.split("/in/")[-1].split("?")[0].rstrip("/")
    if s.startswith("http") or "/" in s:
        return None
    return s


def _norm_city(v):
    s = _clean_text(v)
    if not s:
        return None
    s_clean = _strip_accents(s).lower().strip().strip('"').strip("'")
    if s_clean in CITY_ALIASES:
        return CITY_ALIASES[s_clean]
    # Take first token before comma
    first = s_clean.split(",")[0].strip()
    if first in CITY_ALIASES:
        return CITY_ALIASES[first]
    return _norm_key(first)


def _is_valid_email(v):
    return bool(v and EMAIL_RE.match(v))


def _is_valid_phone(v):
    return bool(v and 7 <= len(v) <= 15)


def _is_valid_linkedin(v):
    return bool(v and len(v) >= 2)


def _is_valid_text(v):
    return bool(v and len(str(v).strip()) >= 1)


def _ci_get(d: dict, *keys):
    lower = {str(k).strip().lower(): v for k, v in d.items()}
    for k in keys:
        v = lower.get(k.strip().lower())
        if v is not None and str(v).strip() != "":
            return v
    return None


def _parse_name(first, last, full=None):
    first = _clean_text(first)
    last = _clean_text(last)
    full = _clean_text(full)
    if first is None and last is not None and "," in last:
        parts = [p.strip() for p in last.split(",", 1)]
        if len(parts) == 2:
            last, first = parts[0] or None, parts[1] or None
    if (first is None or last is None) and full:
        if "," in full:
            parts = [p.strip() for p in full.split(",", 1)]
            last = last or (parts[0] or None)
            first = first or (parts[1] or None)
        else:
            parts = full.split()
            if parts:
                first = first or parts[0]
                last = last or (" ".join(parts[1:]) or None)
    return first, last


def _extract_company_from_headline(headline):
    if not headline:
        return None
    m = re.search(r"@\s*(.+)$", str(headline).strip())
    if m:
        return _clean_text(m.group(1))
    return None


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


def _empty_to_none(value):
    if value is None:
        return None
    s = str(value)
    return None if s == "" else s


def load_csv_to_raw(conn, csv_path: Path, table_name: str, columns: list[str]) -> int:
    if not csv_path.exists():
        return 0
    df = pd.read_csv(csv_path, dtype=str, keep_default_na=False)
    conn.execute(f"TRUNCATE TABLE raw.{table_name}")
    rows = [
        tuple(_empty_to_none(r.get(c, "")) for c in columns)
        for r in df.to_dict(orient="records")
    ]
    placeholders = ", ".join(["%s"] * len(columns))
    col_list = ", ".join(columns)
    with conn.cursor() as cur:
        cur.executemany(
            f"INSERT INTO raw.{table_name} ({col_list}) VALUES ({placeholders})",
            rows,
        )
    return len(rows)


def load_jsonl_files_to_raw(
    conn, files: list[str], table_name: str, include_file: bool = False
) -> int:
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


def load_jsonl_glob_to_raw(
    conn, pattern: str, table_name: str, include_file: bool = False
) -> int:
    files = sorted(glob.glob(pattern))
    return load_jsonl_files_to_raw(conn, files, table_name, include_file)


def collect_provider_call_files(data_dir: Path) -> list[str]:
    patterns = [
        str(data_dir / "provider_calls" / "*.jsonl"),
        str(data_dir / "provider_calls" / "**" / "*.jsonl"),
        "provider_calls/*.jsonl",
        "provider_calls/**/*.jsonl",
        str(data_dir / "2026-*.jsonl"),
        "2026-*.jsonl",
    ]
    seen = {}
    for pat in patterns:
        for fp in sorted(glob.glob(pat, recursive=True)):
            rp = str(Path(fp).resolve())
            if rp not in seen:
                seen[rp] = fp
    return [seen[k] for k in sorted(seen)]


def _ensure_q5_tables(conn):
    conn.execute("""
    CREATE TABLE IF NOT EXISTS analytics.source_field_quality (
        source TEXT NOT NULL,
        field_name TEXT NOT NULL,
        total_records INTEGER NOT NULL,
        non_null_count INTEGER NOT NULL,
        valid_count INTEGER NOT NULL,
        fill_rate DOUBLE PRECISION,
        validity_rate DOUBLE PRECISION,
        quality_score DOUBLE PRECISION,
        PRIMARY KEY (source, field_name)
    )
    """)
    conn.execute("""
    CREATE TABLE IF NOT EXISTS analytics.cross_source_agreement (
        source_a TEXT NOT NULL,
        source_b TEXT NOT NULL,
        field_name TEXT NOT NULL,
        n_overlap INTEGER NOT NULL,
        n_agree INTEGER NOT NULL,
        agreement_rate DOUBLE PRECISION,
        PRIMARY KEY (source_a, source_b, field_name)
    )
    """)
    conn.execute("""
    CREATE TABLE IF NOT EXISTS analytics.person_field_sources (
        person_id TEXT NOT NULL,
        field_name TEXT NOT NULL,
        source TEXT,
        PRIMARY KEY (person_id, field_name)
    )
    """)


def _normalize_person_record(d: dict, source: str, idx: int) -> dict:
    raw_id = _ci_get(d, "id", "record_id", "contact_id", "profile_id",
                     "person_id", "vendor_id", "uuid")
    rec_id = str(raw_id) if raw_id else f"{source}_{idx}"

    email = _norm_email(_ci_get(d, "email", "work_email", "email_address",
                                "primary_email", "e_mail"))
    phone = _norm_phone(_ci_get(d, "phone", "phone_number", "mobile",
                                "mobile_phone", "telephone", "phone_e164"))
    linkedin = _norm_linkedin(_ci_get(d, "linkedin", "linkedin_url",
                                      "linkedin_profile", "profile_url", "profile"))
    company = _clean_text(_ci_get(d, "company", "company_name", "organization",
                                  "organization_name", "org", "employer",
                                  "current_company"))
    first = _ci_get(d, "first_name", "firstname", "given_name", "fname")
    last = _ci_get(d, "last_name", "lastname", "family_name", "surname", "lname")
    full = _ci_get(d, "full_name", "name", "display_name", "profile_name")
    first, last = _parse_name(first, last, full)
    title = _clean_text(_ci_get(d, "title", "job_title", "position", "role", "headline"))
    city = _norm_city(_ci_get(d, "city", "location", "region", "geo", "area"))

    if not company and source == "scraped":
        company = _extract_company_from_headline(title)

    first_norm = _norm_key(first)
    last_norm = _norm_key(last)
    full_norm = " ".join([p for p in (first_norm, last_norm) if p]) or None

    return {
        "source": source,
        "record_id": rec_id,
        "email": email if _is_valid_email(email) else None,
        "linkedin": linkedin if _is_valid_linkedin(linkedin) else None,
        "phone": phone if _is_valid_phone(phone) else None,
        "company": company if _is_valid_text(company) else None,
        "company_norm": _norm_key(company),
        "first_name": first if _is_valid_text(first) else None,
        "last_name": last if _is_valid_text(last) else None,
        "first_norm": first_norm,
        "last_norm": last_norm,
        "full_name_norm": full_norm,
        "title": title if _is_valid_text(title) else None,
        "title_norm": _norm_key(title),
        "city_norm": city,
    }


def _collect_records(data_dir: Path) -> list[dict]:
    records = []

    vendor_fp = resolve_file_path(data_dir, "people/vendor_people.jsonl", "vendor_people.jsonl")
    if vendor_fp.exists():
        with open(vendor_fp, "r", encoding="utf-8") as f:
            for idx, line in enumerate(f):
                if not line.strip():
                    continue
                d = json.loads(line)
                records.append(_normalize_person_record(d, "vendor", idx))

    for src, nested_rel, flat_name in [
        ("crm", "people/crm_contacts.csv", "crm_contacts.csv"),
        ("scraped", "people/scraped_profiles.csv", "scraped_profiles.csv"),
    ]:
        fp = resolve_file_path(data_dir, nested_rel, flat_name)
        if fp.exists():
            with open(fp, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for idx, d in enumerate(reader):
                    records.append(_normalize_person_record(d, src, idx))

    return records


def _compute_field_quality(records: list[dict]) -> list[tuple]:
    field_validators = {
        "email": _is_valid_email,
        "linkedin": _is_valid_linkedin,
        "phone": _is_valid_phone,
        "company": _is_valid_text,
        "first_name": _is_valid_text,
        "last_name": _is_valid_text,
        "title": _is_valid_text,
    }
    stats: dict[tuple, dict] = {}
    for r in records:
        src = r["source"]
        for field, validator in field_validators.items():
            key = (src, field)
            if key not in stats:
                stats[key] = {"total": 0, "non_null": 0, "valid": 0}
            stats[key]["total"] += 1
            v = r.get(field)
            if v is not None:
                stats[key]["non_null"] += 1
                if validator(v):
                    stats[key]["valid"] += 1

    rows = []
    for (src, field), s in stats.items():
        fill_rate = s["non_null"] / s["total"] if s["total"] else None
        validity_rate = s["valid"] / s["total"] if s["total"] else None
        quality_score = (validity_rate or 0) * (fill_rate or 0)
        rows.append((
            src, field, s["total"], s["non_null"], s["valid"],
            fill_rate, validity_rate, quality_score,
        ))
    return rows


def _compute_cross_source_agreement(clusters: dict[int, list[int]], records: list[dict]):
    fields = ["email", "phone", "linkedin", "company", "title"]

    def cmp_val(field, v):
        if v is None:
            return None
        return str(v).strip().lower()

    agg: dict[tuple, dict] = {}
    for members in clusters.values():
        if len(members) < 2:
            continue
        by_source: dict[str, list[int]] = {}
        for m in members:
            by_source.setdefault(records[m]["source"], []).append(m)
        sources = sorted(by_source.keys())
        if len(sources) < 2:
            continue

        for i in range(len(sources)):
            for j in range(i + 1, len(sources)):
                sa, sb = sources[i], sources[j]
                for field in fields:
                    va = {cmp_val(field, records[m].get(field)) for m in by_source[sa]
                          if cmp_val(field, records[m].get(field))}
                    vb = {cmp_val(field, records[m].get(field)) for m in by_source[sb]
                          if cmp_val(field, records[m].get(field))}
                    if not va or not vb:
                        continue
                    key = (sa, sb, field)
                    agg.setdefault(key, {"overlap": 0, "agree": 0})
                    agg[key]["overlap"] += 1
                    if va & vb:
                        agg[key]["agree"] += 1

    rows = []
    for (sa, sb, field), d in agg.items():
        rate = d["agree"] / d["overlap"] if d["overlap"] else None
        rows.append((sa, sb, field, d["overlap"], d["agree"], rate))
    return rows


def _pick_trusted_sources(quality_rows: list[tuple]) -> dict[str, str]:
    best: dict[str, tuple[str, float]] = {}
    for src, field, _total, _nn, _valid, _fill, _vr, score in quality_rows:
        score = score or 0.0
        if field not in best or score > best[field][1]:
            best[field] = (src, score)
    return {field: src for field, (src, _) in best.items()}


def rebuild_person_entities(conn, data_dir: Path) -> int:
    _ensure_q5_tables(conn)
    records = _collect_records(data_dir)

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

    # Pass 1: exact identifiers
    for key_field in ("email", "linkedin", "phone"):
        seen = {}
        for i, r in enumerate(records):
            val = r[key_field]
            if val:
                if val in seen:
                    union(seen[val], i)
                else:
                    seen[val] = i

    # Pass 2: normalized full name + normalized city (bridges CRM <-> Scraped, CRM <-> Vendor)
    by_name_city = {}
    for i, r in enumerate(records):
        fn, ln, city = r.get("first_norm"), r.get("last_norm"), r.get("city_norm")
        if fn and ln and city:
            key = (fn, ln, city)
            if key in by_name_city:
                union(by_name_city[key], i)
            else:
                by_name_city[key] = i

    # Pass 3: normalized full name + company (CRM <-> Vendor)
    by_name_company = {}
    for i, r in enumerate(records):
        fn, ln, co = r.get("first_norm"), r.get("last_norm"), r.get("company_norm")
        if fn and ln and co:
            key = (fn, ln, co)
            if key in by_name_company:
                union(by_name_company[key], i)
            else:
                by_name_company[key] = i

    # Pass 4: normalized full name + title (when city is missing on one side)
    by_name_title = {}
    for i, r in enumerate(records):
        fn, ln, title = r.get("first_norm"), r.get("last_norm"), r.get("title_norm")
        if fn and ln and title:
            key = (fn, ln, title)
            if key in by_name_title:
                union(by_name_title[key], i)
            else:
                by_name_title[key] = i

    # Pass 5: unambiguous full name-only match (only if unique in each source)
    name_sources: dict[str, dict[str, list[int]]] = {}
    for i, r in enumerate(records):
        fn, ln = r.get("first_norm"), r.get("last_norm")
        if fn and ln:
            full = f"{fn} {ln}"
            name_sources.setdefault(full, {}).setdefault(r["source"], []).append(i)
    for full, by_src in name_sources.items():
        # If this name occurs once in multiple sources, union them
        if len(by_src) >= 2 and all(len(idxs) == 1 for idxs in by_src.values()):
            all_idx = [idxs[0] for idxs in by_src.values()]
            for other in all_idx[1:]:
                union(all_idx[0], other)

    clusters: dict[int, list[int]] = {}
    for i in range(len(records)):
        clusters.setdefault(find(i), []).append(i)

    quality_rows = _compute_field_quality(records)
    trusted_by_field = _pick_trusted_sources(quality_rows)
    agreement_rows = _compute_cross_source_agreement(clusters, records)

    conn.execute("TRUNCATE TABLE analytics.source_field_quality")
    conn.execute("TRUNCATE TABLE analytics.cross_source_agreement")
    conn.execute("TRUNCATE TABLE analytics.person_field_sources")
    conn.execute("TRUNCATE TABLE analytics.person_source_map")
    conn.execute("TRUNCATE TABLE analytics.dim_people")

    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO analytics.source_field_quality
               (source, field_name, total_records, non_null_count, valid_count,
                fill_rate, validity_rate, quality_score)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
            quality_rows,
        )
        cur.executemany(
            """INSERT INTO analytics.cross_source_agreement
               (source_a, source_b, field_name, n_overlap, n_agree, agreement_rate)
               VALUES (%s, %s, %s, %s, %s, %s)""",
            agreement_rows,
        )

    map_rows = []
    people_rows = []
    prov_rows = []
    fields = ["email", "linkedin", "phone", "company", "first_name", "last_name", "title"]

    for members in clusters.values():
        member_keys = sorted(f"{records[m]['source']}:{records[m]['record_id']}" for m in members)
        person_id = "per_" + hashlib.sha256("|".join(member_keys).encode("utf-8")).hexdigest()[:12]
        srcs = sorted({records[m]["source"] for m in members})

        for m in members:
            map_rows.append((records[m]["source"], records[m]["record_id"], person_id))

        chosen: dict[str, str | None] = {}
        for field in fields:
            trusted = trusted_by_field.get(field)
            value = None
            source_used = None
            if trusted:
                for m in members:
                    if records[m]["source"] == trusted and records[m].get(field):
                        value = records[m][field]
                        source_used = trusted
                        break
            if value is None:
                for preferred in ("crm", "vendor", "scraped"):
                    for m in members:
                        if records[m]["source"] == preferred and records[m].get(field):
                            value = records[m][field]
                            source_used = preferred
                            break
                    if value is not None:
                        break
            chosen[field] = value
            prov_rows.append((person_id, field, source_used))

        people_rows.append((
            person_id,
            srcs,
            len(members),
            chosen.get("email"),
            chosen.get("linkedin"),
            chosen.get("phone"),
            chosen.get("company"),
        ))

    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO analytics.person_source_map (source, record_id, person_id) VALUES (%s, %s, %s)",
            map_rows,
        )
        cur.executemany(
            """INSERT INTO analytics.dim_people
               (person_id, sources_present, record_count, email, linkedin_url, phone, company)
               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
            people_rows,
        )
        cur.executemany(
            """INSERT INTO analytics.person_field_sources (person_id, field_name, source)
               VALUES (%s, %s, %s)""",
            prov_rows,
        )

    total_people = len(people_rows)
    combo_counts: dict[str, int] = {}
    for members in clusters.values():
        combo = "+".join(sorted({records[m]["source"] for m in members}))
        combo_counts[combo] = combo_counts.get(combo, 0) + 1
    print(f"\nQ5 rebuild: total unique people = {total_people}")
    print("Source-combination breakdown:")
    for combo, cnt in sorted(combo_counts.items(), key=lambda kv: -kv[1]):
        print(f"  {combo}: {cnt}")
    print("Trusted source per field (by quality_score):")
    for field, src in trusted_by_field.items():
        print(f"  {field}: {src}")
    return total_people


def audit_enrich_runs(conn) -> None:
    print("\n--- raw.enrich_runs audit ---")
    try:
        status_rows = conn.execute(
            """
            SELECT COALESCE(lower(trim(status)), '<null>') AS status_norm, COUNT(*)
            FROM raw.enrich_runs
            GROUP BY 1
            ORDER BY 2 DESC
            """
        ).fetchall()
        print("Status variants (normalized):")
        for st, cnt in status_rows:
            print(f"  {st}: {cnt}")
    except Exception as exc:
        print("Status audit failed:", exc)
        conn.rollback()

    try:
        neg_rows = conn.execute(
            """
            SELECT COUNT(*)
            FROM raw.enrich_runs
            WHERE NULLIF(created_at::text, '') IS NOT NULL
              AND NULLIF(started_at::text, '') IS NOT NULL
              AND NULLIF(started_at::text, '')::timestamptz
                  < NULLIF(created_at::text, '')::timestamptz
            """
        ).fetchone()[0]
        print(f"Rows with started_at < created_at: {neg_rows}")
    except Exception as exc:
        print("Negative queue audit failed:", exc)
        conn.rollback()

    try:
        running_finished = conn.execute(
            """
            SELECT COUNT(*)
            FROM raw.enrich_runs
            WHERE lower(trim(status)) = 'running'
              AND NULLIF(finished_at::text, '') IS NOT NULL
            """
        ).fetchone()[0]
        print(f"Running rows with finished_at set: {running_finished}")
    except Exception as exc:
        print("Running audit failed:", exc)
        conn.rollback()

    try:
        terminal_no_finish = conn.execute(
            """
            SELECT COUNT(*)
            FROM raw.enrich_runs
            WHERE lower(trim(status)) IN ('succeeded','success','failed','error','cancelled')
              AND NULLIF(finished_at::text, '') IS NULL
            """
        ).fetchone()[0]
        print(f"Terminal rows missing finished_at: {terminal_no_finish}")
    except Exception as exc:
        print("Finished audit failed:", exc)
        conn.rollback()

    try:
        dup_weeks = conn.execute(
            """
            WITH base AS (
                SELECT
                    date_trunc('week', NULLIF(created_at::text, '')::timestamptz)::date AS week_start,
                    lower(trim(status)) AS status_norm,
                    COALESCE(NULLIF(attempt::text, '')::int, 1) AS attempt,
                    COALESCE(NULLIF(requeue_count::text, '')::int, 0) AS requeue_count,
                    fingerprint
                FROM raw.enrich_runs
                WHERE NULLIF(created_at::text, '') IS NOT NULL
            ),
            weekly AS (
                SELECT
                    week_start,
                    COUNT(*) AS total_rows,
                    COUNT(DISTINCT fingerprint) AS distinct_fp
                FROM base
                WHERE status_norm IN ('succeeded','success')
                  AND attempt = 1
                  AND requeue_count = 0
                  AND fingerprint IS NOT NULL
                GROUP BY week_start
            )
            SELECT week_start, total_rows, distinct_fp,
                   ROUND(total_rows::numeric / NULLIF(distinct_fp, 0), 2) AS ratio
            FROM weekly
            WHERE total_rows > distinct_fp * 1.5
            ORDER BY week_start
            """
        ).fetchall()
        if dup_weeks:
            print("Weeks with duplicate submissions:")
            for wk, tot, dist, ratio in dup_weeks:
                print(f"  {wk}: total={tot}, distinct={dist}, ratio={ratio}x")
        else:
            print("No weeks with >1.5x duplicate fingerprints.")
    except Exception as exc:
        print("Duplicate fingerprint audit failed:", exc)
        conn.rollback()


def audit_provider_calls(conn) -> None:
    print("\n--- raw.provider_calls audit ---")
    try:
        total = conn.execute("SELECT COUNT(*) FROM raw.provider_calls").fetchone()[0]
        print(f"Total raw rows: {total}")
    except Exception as exc:
        print("Total count audit failed:", exc)
        conn.rollback()
        return

    try:
        schema = conn.execute(
            """
            SELECT
                COUNT(*) FILTER (
                    WHERE payload ? 'ts' AND payload->>'ts' ~ '^[0-9]+$'
                ) AS epoch_ms_rows,
                COUNT(*) FILTER (
                    WHERE payload ? 'called_at'
                      AND NULLIF(payload->>'called_at','') IS NOT NULL
                ) AS iso_ts_rows
            FROM raw.provider_calls
            """
        ).fetchone()
        print(f"Schema variant rows (epoch-ms ts / ISO called_at): {schema[0]} / {schema[1]}")
    except Exception as exc:
        print("Schema audit failed:", exc)
        conn.rollback()

    try:
        dup = conn.execute(
            """
            SELECT COUNT(*) - COUNT(DISTINCT COALESCE(payload->>'id', payload->>'call_id'))
            FROM raw.provider_calls
            WHERE COALESCE(payload->>'id', payload->>'call_id') IS NOT NULL
            """
        ).fetchone()[0]
        print(f"Duplicate call_id rows: {dup}")
    except Exception as exc:
        print("Duplicate audit failed:", exc)
        conn.rollback()

    try:
        keys = conn.execute(
            """
            SELECT
                COALESCE(lower(trim(COALESCE(payload->>'key', payload->>'key_type'))), '<null>') AS key_type,
                COUNT(*)
            FROM raw.provider_calls
            GROUP BY 1
            ORDER BY 2 DESC
            """
        ).fetchall()
        print("Key types:", {k: v for k, v in keys})
    except Exception as exc:
        print("Key audit failed:", exc)
        conn.rollback()

    try:
        provs = conn.execute(
            """
            SELECT lower(trim(payload->>'provider')) AS provider, COUNT(*)
            FROM raw.provider_calls
            WHERE payload->>'provider' IS NOT NULL
            GROUP BY 1
            ORDER BY 2 DESC
            """
        ).fetchall()
        print("Providers (normalized):", {p: v for p, v in provs})
    except Exception as exc:
        print("Provider audit failed:", exc)
        conn.rollback()

    try:
        months = conn.execute(
            """
            SELECT
                to_char(
                    CASE
                        WHEN payload->>'ts' ~ '^[0-9]+$'
                            THEN to_timestamp((payload->>'ts')::bigint / 1000.0) AT TIME ZONE 'UTC'
                        WHEN NULLIF(payload->>'called_at', '') IS NOT NULL
                            THEN (payload->>'called_at')::timestamptz AT TIME ZONE 'UTC'
                        ELSE NULL
                    END,
                    'YYYY-MM'
                ) AS month,
                COUNT(*)
            FROM raw.provider_calls
            WHERE payload->>'ts' ~ '^[0-9]+$'
               OR NULLIF(payload->>'called_at', '') IS NOT NULL
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()
        print("Months present (UTC):", {m: v for m, v in months})
    except Exception as exc:
        print("Month audit failed:", exc)
        conn.rollback()

    try:
        sources = conn.execute(
            """
            SELECT COALESCE(source_file, '<null>') AS source_file, COUNT(*)
            FROM raw.provider_calls
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()
        print("Source files:", {s: v for s, v in sources})
    except Exception as exc:
        print("Source file audit failed:", exc)
        conn.rollback()


def audit_q3_prereqs(conn) -> None:
    print("\n--- Q3 prereqs audit ---")
    for label, q in [
        ("credit_ledger rows", "SELECT COUNT(*) FROM raw.credit_ledger"),
        ("credit_ledger charge rows",
         "SELECT COUNT(*) FROM raw.credit_ledger WHERE lower(trim(kind))='charge'"),
        ("plans rows", "SELECT COUNT(*) FROM raw.plans"),
        ("workspace_plan_history rows", "SELECT COUNT(*) FROM raw.workspace_plan_history"),
        ("workspaces rows", "SELECT COUNT(*) FROM raw.workspaces"),
    ]:
        try:
            n = conn.execute(q).fetchone()[0]
            print(f"  {label}: {n}")
        except Exception as exc:
            print(f"  {label}: ERROR {exc}")
            conn.rollback()

    try:
        kinds = conn.execute(
            """
            SELECT lower(trim(kind)) AS kind, COUNT(*),
                   SUM(NULLIF(credits::text, '')::numeric)
            FROM raw.credit_ledger
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()
        print("credit_ledger by kind (rows, total credits):")
        for k, n, s in kinds:
            print(f"  {k}: {n} rows, {s} credits")
    except Exception as exc:
        print("Kind audit failed:", exc)
        conn.rollback()


def main():
    db_url = os.getenv("DATABASE_URL", DEFAULT_URL)
    data_dir = resolve_data_dir()

    with psycopg.connect(db_url) as conn:
        with conn.transaction():
            conn.execute(Path("sql/01_schemas.sql").read_text(encoding="utf-8"))

            load_csv_to_raw(
                conn, resolve_file_path(data_dir, "workspaces.csv", "workspaces.csv"),
                "workspaces", ["workspace_id", "name", "plan", "byok", "created_at"],
            )
            load_csv_to_raw(
                conn, resolve_file_path(data_dir, "workspace_plan_history.csv", "workspace_plan_history.csv"),
                "workspace_plan_history", ["workspace_id", "plan", "effective_from"],
            )
            load_csv_to_raw(
                conn, resolve_file_path(data_dir, "users.csv", "users.csv"),
                "users", ["user_id", "workspace_id", "email", "created_at"],
            )
            load_csv_to_raw(
                conn, resolve_file_path(data_dir, "plans.csv", "plans.csv"),
                "plans", ["plan", "usd_per_credit"],
            )
            load_csv_to_raw(
                conn, resolve_file_path(data_dir, "provider_quotas.csv", "provider_quotas.csv"),
                "provider_quotas", ["provider", "month", "monthly_quota_calls"],
            )
            load_csv_to_raw(
                conn, resolve_file_path(data_dir, "enrich_runs.csv", "enrich_runs.csv"),
                "enrich_runs",
                [
                    "run_id", "workspace_id", "user_id", "source", "created_at",
                    "started_at", "finished_at", "heartbeat_at", "status",
                    "attempt", "requeue_count", "row_count", "request_json", "fingerprint",
                ],
            )
            load_csv_to_raw(
                conn, resolve_file_path(data_dir, "credit_ledger.csv", "credit_ledger.csv"),
                "credit_ledger", ["entry_id", "workspace_id", "run_id", "at", "kind", "credits"],
            )
            load_csv_to_raw(
                conn, resolve_file_path(data_dir, "product_events.csv", "product_events.csv"),
                "product_events", ["event_id", "workspace_id", "user_id", "event", "at"],
            )

            load_csv_to_raw(
                conn, resolve_file_path(data_dir, "marketing/ad_spend.csv", "ad_spend.csv"),
                "ad_spend", ["date", "platform", "campaign", "currency", "spend", "clicks"],
            )
            load_csv_to_raw(
                conn, resolve_file_path(data_dir, "marketing/signup_attribution.csv", "signup_attribution.csv"),
                "signup_attribution",
                [
                    "workspace_id", "signup_at", "first_utm_source", "first_utm_medium",
                    "first_utm_campaign", "first_referrer", "last_utm_source",
                    "last_utm_medium", "last_utm_campaign", "landing_page",
                ],
            )
            load_csv_to_raw(
                conn, resolve_file_path(data_dir, "billing/subscriptions.csv", "subscriptions.csv"),
                "subscriptions",
                [
                    "subscription_id", "workspace_id", "plan", "billing_period",
                    "price_usd", "started_at", "ended_at", "end_reason",
                ],
            )
            load_csv_to_raw(
                conn, resolve_file_path(data_dir, "billing/invoices.csv", "invoices.csv"),
                "invoices",
                [
                    "invoice_id", "workspace_id", "subscription_id", "issued_at",
                    "period_start", "period_end", "amount", "currency", "status",
                ],
            )

            provider_files = collect_provider_call_files(data_dir)
            print(f"provider_calls files discovered: {len(provider_files)}")
            for fp in provider_files:
                print(f"  - {fp}")
            n_provider_rows = load_jsonl_files_to_raw(
                conn, provider_files, "provider_calls", include_file=True
            )
            print(f"provider_calls rows loaded: {n_provider_rows}")

            vendor_fp = resolve_file_path(data_dir, "people/vendor_people.jsonl", "vendor_people.jsonl")
            load_jsonl_glob_to_raw(conn, str(vendor_fp), "vendor_people", include_file=False)

            conn.execute(Path("sql/02_clean_and_audit.sql").read_text(encoding="utf-8"))
            conn.execute(Path("sql/03_analytics_marts.sql").read_text(encoding="utf-8"))
            unique_people = rebuild_person_entities(conn, data_dir)

            audit_rows = conn.execute(
                "SELECT issue_code, table_name, rows_affected FROM clean.cleaning_audit_log ORDER BY audit_id"
            ).fetchall()

        audit_enrich_runs(conn)
        audit_provider_calls(conn)
        audit_q3_prereqs(conn)

    print("Rebuild complete. Unique people:", unique_people)
    for code, tbl, cnt in audit_rows:
        print(f"  [{code}] {tbl}: {cnt} rows")


if __name__ == "__main__":
    main()