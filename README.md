# Propulse Analytics — Data Quality Pipeline

> **"How do we know our data is trustworthy before it reaches a dashboard?"**

A production-grade data quality framework built for subscription businesses managing multiple partners. Runs 12 automated checks across 5 categories on the Silver layer — and blocks pipeline promotion if any check fails.

---

## Business Context

**The problem:** A SaaS subscription platform aggregates data from 3 media partners (HealthMedia, WellnessPress, NutriDigital) across subscribers, transactions, and email events. Every month, leadership makes decisions based on a single number: **MRR**.

That number is wrong if:
- A subscriber appears twice because an ingestion job was retried without deduplication
- A payment was recorded on a churned subscriber because of a referential integrity gap
- A conversion date was swapped with a churn date by a bad transformation

None of these errors are visible on a dashboard. They look like perfectly formatted rows. A director looking at a €503 MRR figure for November has no way to know whether it reflects reality or a silent pipeline bug — unless someone built the checks.

**The rule in subscription data:** one corrupted row in subscribers can overstate MRR, one orphaned transaction can inflate LTV, one impossible churn date can corrupt a retention model trained on that feature. The cost of bad data compounds — it doesn't stay in one table.

This framework answers the question before the data moves to Gold: **"Is this Silver layer fit for business use?"**

**Dataset:** 10,000 subscribers · 21,900 transactions · 423,000 email events · 3 partners · Silver layer output from Project 1

---

## Technical Stack

| Layer | Tool | Why |
|---|---|---|
| Query engine | **DuckDB** | Analytical SQL on local Parquet — each check is a single declarative query |
| Language | **Python 3** | Orchestration, threshold logic, JSON report generation |
| Storage format | **Parquet** (input) + **JSON** (report) | Reads Silver layer directly — no data movement needed |
| Input | **Silver layer** from Project 1 | Checks run on cleaned data, not raw — validates the transformation layer, not the source |

---

## The 5 Categories of Checks

### 1. Completeness — Are the mandatory fields always populated?

**Business reason:** `subscriber_id`, `partner_id`, `acquisition_date`, and `monthly_amount` are the four fields that every downstream query joins, groups, or aggregates on. A null in `subscriber_id` breaks every join. A null in `monthly_amount` silently drops that subscriber from MRR calculations. These four fields are non-negotiable — their absence means the row is analytically worthless.

**Threshold:** FAIL if any column exceeds 1% nulls. Above that rate, the missing data is no longer isolated noise — it signals a systemic ingestion failure.

### 2. Duplicates — Is each entity represented exactly once?

**Business reason:** A duplicated `subscriber_id` double-counts that subscriber in every cohort analysis, conversion rate, and MRR calculation. A duplicated `transaction_id` is even more dangerous: it may trigger a double-debit in a downstream billing reconciliation. Deduplication is one of the most common Silver-layer failures — it happens every time a pipeline is retried without an idempotency check.

**Threshold:** FAIL if any duplicate exists. Zero tolerance. A single duplicate on a primary key is a pipeline bug, not a data edge case.

### 3. Referential Integrity — Does every activity have a valid owner?

**Business reason:** `email_events` and `transactions` are only meaningful if they can be attributed to a real subscriber. An orphaned transaction — one whose `subscriber_id` doesn't exist in the subscriber table — cannot be assigned to a partner, a channel, or a revenue period. It inflates LTV, corrupts churn attribution, and produces "ghost revenue" that disappears when someone eventually joins the tables. Orphans appear when GDPR deletions are applied to one table but not propagated downstream, or when cross-source joins fail silently.

**Threshold:** FAIL if any orphaned record exists across either table.

### 4. Business Rules — Are the domain invariants respected?

**Business reason:** These are facts that must be true in the real world — not just technically valid data. A converted subscriber with a zero monthly amount is impossible: if they converted, they agreed to a price. A churn date before a conversion date is a logical impossibility: you can't cancel a subscription before you had one. An engagement score outside {0, 1, 2} is a transformation bug that would corrupt any ML model trained on that feature. None of these violations can be caught by a data type check — they require business logic encoded as queries.

**Threshold:** FAIL if any violation exists. These are hard invariants, not soft warnings.

### 5. Anomaly Detection — Is the transaction volume behaving normally?

**Business reason:** A sudden 40% drop in monthly transaction count doesn't look like bad data — it looks like a business problem. But it's actually the most common signature of a pipeline failure: a partition was skipped, a date filter was off by one month, or a source file was missing. Conversely, a spike may indicate a double-ingestion. A z-score approach (flag months beyond ±2 standard deviations) distinguishes normal seasonal variation from pipeline-induced ruptures, and prevents Finance from presenting inaccurate monthly numbers to the board.

**Threshold:** FAIL if any month exceeds ±2σ from the historical mean. Flagged months are listed by name with their z-score and direction (SPIKE or DROP).

---

## Results

```
Total checks run                12
Passed                          12  (100%)
Failed                           0

Check 1 — Completeness          4/4 PASS   0.00% nulls across all critical columns
Check 2 — Duplicates            2/2 PASS   0 duplicate subscriber_id, 0 duplicate transaction_id
Check 3 — Referential Integrity 2/2 PASS   0 orphans in email_events, 0 orphans in transactions
Check 4 — Business Rules        3/3 PASS   0 bad amounts, 0 impossible dates, 0 out-of-range scores
Check 5 — Anomaly Detection     1/1 PASS   mean = 1,222 tx/month, σ = 572 — no month beyond ±2σ

Global score: 100%
Report saved: reports/quality_report.json
```

---

## Key Insight — Exit Code as a Pipeline Gate

The script exits with code `1` if any single check fails. Exit code `0` only when score = 100%.

This is not cosmetic. In a production pipeline, this pattern means:

```
python quality_checks.py && python promote_silver_to_gold.py
```

If any check fails, `promote_silver_to_gold.py` never runs. **Zero corrupted data reaches the Gold layer.** The promotion step is gated by data quality — the same way a CI/CD pipeline refuses to deploy if tests fail.

Without this gate, bad data silently flows downstream, gets cached in dashboards, and surfaces three weeks later when a finance analyst notices the MRR doesn't reconcile. By then, the root cause is buried under two more pipeline runs.

---

## Production Equivalent

> **"This runs on a laptop today — here's how it maps to a production data stack."**

| Local (this repo) | Production equivalent |
|---|---|
| `quality_checks.py` | **dbt tests** (`not_null`, `unique`, `relationships`, custom `expression_is_true`) — same logic, declarative YAML |
| `sys.exit(1)` on failure | **Airflow** task with `on_failure_callback` → blocks downstream DAG tasks from running |
| Z-score anomaly check | **Great Expectations** `expect_column_stdev_to_be_between` + Slack alerting on breach |
| `reports/quality_report.json` | **Elementary** or **Monte Carlo** dashboard — centralised DQ observability with historical trends |
| Single script run | **Airflow DAG** step between Silver completion and Gold promotion, triggered on schedule or S3 event |
| Manual threshold tuning | **Anomaly auto-thresholds** via ML baselines (Monte Carlo, Atlan) — self-adjusting to seasonality |

**The dbt equivalent of Check 4 (business rules):**
```yaml
# models/silver/subscribers.yml
- name: monthly_amount
  tests:
    - dbt_utils.expression_is_true:
        expression: "monthly_amount > 0"
        condition: "is_converted = TRUE"
        name: converted_subscribers_must_have_positive_amount
```

Each check in this script corresponds to a named dbt test. The translation is 1:1 — the SQL logic is identical, only the orchestration layer changes.

---

## Run Locally

```bash
# Install dependencies
pip install duckdb pandas

# Run all 12 checks
python quality_checks.py

# Check the full report
cat reports/quality_report.json
```

**Output:** `[PASS] ✓` or `[FAIL] ✗` per check with affected row count + business explanation, global score in terminal, JSON report saved to `reports/quality_report.json`.

**Exit codes:**
- `0` — all checks passed, Silver layer is production-ready
- `1` — at least one check failed, Silver layer must not be promoted to Gold

---

## Repository Structure

```
03-data-quality/
├── quality_checks.py          # 12 DuckDB checks across 5 categories
├── reports/
│   └── quality_report.json    # Timestamped report with per-check results + score
└── README.md
```

**Input data** (from Project 1 — Silver layer):
```
../propulse-analytics-portfolio/data/silver/
├── subscribers.parquet        # 10,000 subscribers
├── transactions.parquet       # 21,900 transactions
└── email_events.parquet       # 423,000 email events
```
