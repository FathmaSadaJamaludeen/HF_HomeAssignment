# HyreFlow Analytics Database (Take-Home)

This project turns the raw CSV and JSONL files in `raw/` into a clean, repeatable **PostgreSQL** analytics database and uses it to answer the seven team questions with SQL views and charts.

---

## Quick Start (One-Command Rebuild)

### 1. Prerequisites
* Python 3.12+ (with packages from `requirements.txt`)
* PostgreSQL running locally
* A `.env` file with your database connection string (see `.env.example`):
  ```env

### Command to rebuild: 

python3 scripts/build_db.py

### Command to generate charts: 

python3 scripts/generate_charts.py

### Project Structure: 
.
├── raw/                        # Original source CSV and JSONL files (never modified)
├── scripts/
│   ├── build_db.py             # Loads raw data, runs SQL scripts, merges people
│   └── generate_charts.py      # Queries analytics views and saves PNG charts
├── sql/
│   ├── 01_schemas.sql          # Creates raw, clean, analytics schemas & tables
│   ├── 02_clean_and_audit.sql  # Cleans data and logs fixes to cleaning_audit_log
│   └── 03_analytics_marts.sql  # Reporting views for Q1–Q7
├── outputs/charts/             # Generated PNG charts
├── requirements.txt
└── README.md

### Answers to the questions in BRIEF.md

1. Is enrichment slow? 

Short answer would be No.  

Based on my research, I was able to conclude that the enrichment time for system that queries an average of 100 - 500 cvs would be from 1 - 5 minutes. 

But based on the graph and the data it's clear that the tail queueing is slow. What this means is that the tasks at the very end (final 1% - 5% of the task) are taking long to finish. 

So this causes a delay, and users could potentially wait a lot longer than intended. 

2. 

Provider C is the largest consumer. Provider D is closest to running out and provider E has made 4918 calls against a 4600 quota, therefore exceeding budget. 

ws_014 makes up roughly 40% of the total managed provider cals. 

Provider E has already run out and will likely be running out again in december. 

3.

Yes we are losing money on a few customers, specificially ws_045, then ws_030 including the small free-tier tasks. 

Main cause is the "Miss rate". This happens when the customers run an enrichment job and then we find nothing. SInce the provider costs remain same regardless of hit or miss, we're losing money. 

Roughly a bit under 50%. 

There are two main issues. The first one is that paid customers have bad data. and the second is that the free tier customers burn paid provider calls. 

4. 

The Revenue steadily increased and reached to around 14k in october but then dropped to 9.5k in November. 

Hence, strong product market traction and revenue growth was seen unti october, but november exposed a traction issue that is actively being diagnosed and fixed. 

5. 

2251 total unique people. 

For emails, phone and company detaild CRM is the trustworthy one. For First and ast name any would be fine since they are all 100& filled and valid. For Linkedin use scraped since it's 100% filled. 

Now 195 CRM & Vendoe merges are name-based and should not be audited for false positives, and around 226 scraped only profiles have no contact details. 

6. 

LinkedIn is the best paid channel. 

Now, linkedin pays for itself and brings 100% paying conversions and pays back in under 3 months. 

Partner Blog makes almost as much cash revenue as LinkedIn at zero cost. 

Goofle Organic have free customers who pay real money and is worth further investment even though retention is a bit weaker. 

Google ads is mostly a closing channel, and not a demand-creation channel. THe 20 paying customers it gets credit for were brought in by Linkedin, partner Blog or organic search - google ust caught them when they returned your name. So best thing to do here is to optimize it as a closing channel and not invest for generic clicks. 

Meta, you paid 8660 for 2 customers who already left. 

Newslettser, had 0$ spent and 2 signups where 1 paid and then chruned off. it's low priority. 


7. 

Our current MRR is 9467/month across 26 paid workspaces. 

Our MRR grew nearly 7x from June to October, but then dropped 32% in November. 

We are actually leaking revenue in the below aspects: 
  1. Customers cancelling - 16 paying customers cancelled in November. $ of them were scale accounts and 12 were growth/starter. This is the biggest leak. (Took MRR down from $13879 to $9467)

  2. Faild payments - certain customers card/payment failed and haven't been chased. ($1341 is recoverable, but $799 is lost since thecustomer cancelled.)

  3. Refunds - one customer got a refund ($199)

  4. Unprofitable uasage - 31 of 63 workspaces lose money on usage since the provider cost is more than the credit revenue due to misses. 

  5. Wasted ad expenditure - for meta ads spent $8660 only for 2 customers that ended up cancelling. 

