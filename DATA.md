# Data

All of this is made up. Data providers are anonymised as `provider_a` to `provider_f`.

Enrichment activity covers 1 Sep to 30 Nov 2026; signups go back to May; ad spend and billing go back to June. Timestamps are UTC unless they carry an offset.

## The product

A recruiting tool. Customers (workspaces) run enrichments: they search for people and fill in emails, LinkedIn profiles, phone numbers and company info by calling third-party data providers.

- Paid plans pay a subscription, plus credits for enrichments. The price per credit depends on the plan (`plans.csv`). Free-plan credits are given away.
- Subscriptions are billed monthly, or once a year upfront for annual plans.
- Each field is looked up from providers in a fixed order, stopping at the first hit:

  | field | providers, in order |
  |---|---|
  | email | provider_c → provider_a → provider_b |
  | linkedin | provider_d |
  | phone | provider_e → provider_f |
  | company | provider_d |

- Most workspaces use our provider accounts. Some bring their own provider keys (BYOK); their runs don't use credits.
- We buy a fixed number of calls per provider per calendar month (`provider_quotas.csv`). Every call made with our keys that returns HTTP 200 counts, whether or not it found anything.
- If a workspace repeats an identical request within 15 minutes of the last time we actually ran it, we return that result for free and make no provider calls. Free repeats don't restart the 15 minutes.

## Files in `raw/`

| file | contents |
|---|---|
| workspaces.csv | workspace_id, name, plan (current), byok, created_at |
| workspace_plan_history.csv | workspace_id, plan, effective_from |
| users.csv | user_id, workspace_id, email, created_at |
| plans.csv | plan, usd_per_credit |
| provider_quotas.csv | provider, month, monthly_quota_calls |
| enrich_runs.csv | one row per enrichment request. `created_at` = submitted, `started_at` = picked up by a worker, `finished_at` = done (empty if never finished), `heartbeat_at` = the worker's last sign of life. A run is re-queued if its worker dies (`attempt`, `requeue_count`). `request_json` = tool, filters and fields wanted. `fingerprint` = hash of workspace + request. |
| credit_ledger.csv | entry_id, workspace_id, run_id, at, kind (reserve / charge / release / refund), credits |
| provider_calls/YYYY-MM-DD.jsonl | one line per call to a data provider, one file per day |
| product_events.csv | product analytics from the web app: event_id, workspace_id, user_id, event, at |
| marketing/signup_attribution.csv | one row per workspace signup: workspace_id, signup_at, first_utm_source / _medium / _campaign, first_referrer, last_utm_source / _medium / _campaign, landing_page |
| marketing/ad_spend.csv | date, platform, campaign, currency, spend, clicks |
| billing/subscriptions.csv | subscription_id, workspace_id, plan, billing_period (monthly / annual), price_usd (per billing period), started_at, ended_at, end_reason |
| billing/invoices.csv | invoice_id, workspace_id, subscription_id, issued_at, period_start, period_end, amount, currency, status |
| people/vendor_people.jsonl | people from a data vendor we pay for |
| people/crm_contacts.csv | contacts recruiters typed in |
| people/scraped_profiles.csv | public profiles we scraped |

## Product changelog

- 2026-09-08: faster dashboard tables
- 2026-10-01: new pricing page (prices unchanged)
- 2026-10-15: phone number enrichment launched
- 2026-11-03: CRM list views redesigned
- 2026-11-17: dark mode
