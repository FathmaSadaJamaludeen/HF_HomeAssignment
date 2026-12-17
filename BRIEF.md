# Analytics Engineer Intern: take-home

Build an analytics database in Postgres from the data in `raw/`, then use it to answer seven questions from our team.

There's no deadline, but we look at repos in the order they come in and book calls as we go. If you send yours late, we may have already hired someone.

Use AI as much as you like. On the call we'll ask why you did things, so every decision in the repo should be one you can explain.

`DATA.md` describes the files and how the product works.

## Requirements

- One command rebuilds the whole database from `raw/`, and running it again doesn't change the result.
- Find the data problems and fix them in code. In your README, list each one: what it is, how many rows it affects, how you fixed it, and where the fix lives.
- One row per unique person across the three people sources, plus a table `person_source_map (source, record_id, person_id)` that maps every source record to its person. `source` is `vendor`, `crm` or `scraped`.

## Questions

1. Founder: "Customers say enrichment is slow. Is it?"
2. Ops: "Who is eating our provider quota, and are we going to run out?"
3. Founder: "Are we losing money on any customers?"
4. Founder: "Are we growing? I need something for investors."
5. Data: "Our three people sources overlap. How many unique people do we actually have, and which source should we trust for what?"
6. Marketing: "Which channels bring us customers who actually pay, and what does each one cost us?"
7. RevOps: "What's our MRR, how is it moving, and where are we leaking revenue?"

Answer with charts, in any tool.

## What to send

A link to your GitHub repo (public is fine), with the rebuild command in the README.

If it runs and your people merge holds up, we'll set up a call to go through it.
