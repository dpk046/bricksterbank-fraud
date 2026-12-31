# BricksterBank: fraud decided before the card is authorised

BricksterBank scores card transactions at T+24h and loses about $40M a year to fraud it finds a day late. This build decides at the swipe, **before the authorisation goes back**, in **12.9 ms at p50**: one Lakebase call counts the tap and reads the card's features, the rules model scores in-process, and a second call records the decision. A Spark stream keeps the card features that decision reads up to date, and a medallion keeps the bank's record.

Built on Databricks Free Edition with Python and SQL only. The card network's switch is simulated; everything from `authorise()` onward is the real build.

![How a swipe is decided](images/architecture.gif)

## Results

| Measure | Result | How it was measured |
|---|---|---|
| Decision latency | 12.9 ms p50 · 15.5 ms p95 · 19.7 ms p99 | 200 sequential `authorise()` calls (`06_tests_and_metrics`) |
| …of which Lakebase lookup / scoring / decision write (two Lakebase calls) | 6.0 ms / 0.6 ms / 3.0 ms (p50) | same run |
| Fraud dollars stopped at the swipe | 84% ($3,854 of $4,596), 23 of 50 frauds | hot-path decisions on demo batch 4 against its planted labels |
| Frauds flagged after the stream's re-score | 34 of 50 | same batch |
| Genuine swipes falsely declined | 0.10% (1.64% sent to step-up) | re-scores of all genuine events |
| Checks | 22 in `06_tests_and_metrics` | counts vs generator, replay, Lakebase vs Delta, hot-path behaviour |

The catch rate proves the plumbing, not the rules: the fraud is planted by the generator, and the amount-spike weight was raised after it missed every spike in a test batch. Real tuning needs shadow mode on labelled traffic.

## Three paths around Lakebase

| Path | What it does | Where |
|---|---|---|
| **Hot** (per swipe) | `authorise()`: one call to `authorise_lookup()` counts the tap and reads profile + features → score with `fraud_rules@champion` → insert into `auth_decisions` → answer | `hot_path.py`, Lakebase |
| **Warm** (seconds) | Auto Loader → dedupe + quality → `card_events` → features → point-in-time re-score → review queue → upsert `card_features` + `card_risk_score` into Lakebase | `04_fraud_stream_job` |
| **Cold** (record) | bronze → silver, failed rows to quarantine with the reason | `03_medallion_job` |

Lakebase holds the **current state** (one row per card); Delta holds the **history**.

## Run it

| # | Notebook | What it does |
|---|---|---|
| 1 | `01_setup` (mode `full`) | Reference data, the generator, batches 0–2, Lakebase tables, functions and profiles. **Resets everything.** |
| 2 | `02_rules_model` | Registers `fraud_rules` and points `@champion` at the new version |
| 3 | `03_medallion_job` | bronze → silver + quarantine |
| 4 | `04_fraud_stream_job` | features, re-scores, review queue, Lakebase upsert |
| 5 | `05_demo` | A fresh batch decided at the swipe, published, processed by 3 and 4, catch rate shown. Rerun freely: each run makes a new batch |
| 6 | `06_tests_and_metrics` | Every check (PASS/FAIL), the replay test, a latency benchmark, gold tables |

`app/` is a read-only Streamlit console over both catalogs (Delta and the Lakebase catalog in Unity Catalog), with a Refresh button and a tab per decision.

If Lakebase was switched off by the Free Edition quota, the first cell of 04 and 05 switches the endpoint back on.

## Files

```
01_setup.ipynb             02_rules_model.ipynb       03_medallion_job.ipynb
04_fraud_stream_job.ipynb  05_demo.ipynb              06_tests_and_metrics.ipynb
fraud_rules.py             the rules, pure Python (no Spark, no I/O)
hot_path.py                authorise(): connect, load @champion, decide one swipe
app/                       app.py, app.yaml, requirements.txt
images/                    architecture.gif
```

## Found by the tests

The replay test caught a real bug: the rules were promoted from v2 to v3 between a run and its replay, and the review queue, built from the fresh v3 scores, disagreed with the stored scores (452 → 563 rows). The review queue now derives from `transaction_scores`, the score of record.

## Built vs proposed

**Built:** inline burst counter, decision before authorisation, retry-safe decisions keyed on `txn_id`, a stand-in when Lakebase is unreachable (about 100 ms), a stream with replay repair, point-in-time re-scores, a review queue, the medallion with quarantine, a read-only console, and a test notebook.

**Proposed for production:**
- the feature path in real-time mode (GA for Structured Streaming on classic compute; Free Edition is serverless only, so this build uses `availableNow`), with history, re-scores and MERGE in a micro-batch stream;
- streaming Feature Views into the Lakebase online store, about 300 ms fresh; profiles as synced tables;
- a decision service that owns the counter and the decision record, calling a stateless Model Serving scorer;
- claim the `txn_id` in the first round trip, answer before writing the decision, hold the card after a decline;
- `auth_decisions` partitioned by day in Lakebase, full history in Delta;
- a learned model behind the same `@champion` slot, trained on the features the hot path actually used.

## Known gaps

- Rules tuned on planted fraud; no learned model yet.
- Card testing is missed at the swipe (needs merchant counts the counter does not keep).
- Fixed 60-second tap window; a sliding window is designed and tested, not wired in.
- Stand-in decisions are not logged yet.
- One score per `txn_id`; production keys it on `(txn_id, model_version)`.
- Two copies of one `txn_id` arriving at the same moment can race; the fix is the claim above.
