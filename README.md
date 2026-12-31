# BricksterBank: fraud decisions before authorisation

Today BricksterBank scores card transactions at T+24h and loses about $40M a year. This build makes a fraud decision **at the swipe, before the authorisation goes back**: one Lakebase round trip plus an in-process rules model, about 10 ms. A Spark stream keeps the card features that decision reads up to date.

Built on Databricks Free Edition with Python and SQL only. The switch and the card network are simulated. Everything from `authorise()` onward is the real build.

## Three paths

| Path | What it does | Where |
|---|---|---|
| **Hot** (per swipe) | `authorise()`: one call to `authorise_lookup()` (counts the tap, reads the profile and features) → score with `fraud_rules@champion` → insert into `auth_decisions` | `hot_path.py`, Lakebase |
| **Warm** (seconds) | Auto Loader → dedupe and quality checks → `card_events` → features → point-in-time re-score → review queue → upsert `card_features` + `card_risk_score` into Lakebase | `04_fraud_stream_job` |
| **Cold** (record) | bronze → silver, with failed rows in quarantine | `03_medallion_job` |

Lakebase holds the **current state** (one row per card). Delta holds the **history**.

## Run order (first time)

| # | Notebook | What it does |
|---|---|---|
| 1 | `01_setup` (mode `full`) | Reference data, the generator, batches 0–2, and the Lakebase tables, functions and profiles. **It resets everything.** |
| 2 | `02_rules_model` | Registers `fraud_rules` and points `@champion` at the new version |
| 3 | `03_medallion_job` | bronze → silver + quarantine |
| 4 | `04_fraud_stream_job` | Features, re-scores, review queue, Lakebase upsert |
| 5 | `05_demo` | Generates a fresh batch, decides every swipe at the swipe, publishes it, runs 3 and 4, and shows the catch rate. Rerun as often as you like: each run makes a new batch. |
| 6 | `06_tests_and_metrics` | Every check (PASS/FAIL), including the replay test, then a latency benchmark and the gold tables. |

`app/` is the read-only Streamlit console. It reads both catalogs through a SQL warehouse; press **Refresh** after a demo run.

Expected after the first pass through steps 1–4: bronze 6,113 rows, silver 6,035, quarantine 21, labels 50, scores 6,035.

## Files

```
01_setup.ipynb             02_rules_model.ipynb       03_medallion_job.ipynb
04_fraud_stream_job.ipynb  05_demo.ipynb              06_tests_and_metrics.ipynb
fraud_rules.py             the rules, pure Python (no Spark, no I/O)
hot_path.py                authorise(): connect, load @champion, decide one swipe
app/                       app.py, app.yaml, requirements.txt
```

## Built vs proposed

**Built:** inline burst counter, decision before authorisation, retry-safe decisions, a stand-in when Lakebase is unreachable, a stream with replay repair, point-in-time re-scores, a review queue, the medallion with quarantine, a read-only console and a test notebook.

**Proposed for production:** a continuous stream in real-time mode (Free Edition only runs `availableNow`), a Model Serving endpoint in front of `authorise()`, a sliding tap window, a request deadline with a fallback log, `transaction_scores` keyed on `(txn_id, model_version)`, and a learned model behind the same `@champion` slot. The design and its trade-offs are written up in the design doc that accompanies the submission.
