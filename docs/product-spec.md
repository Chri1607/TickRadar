# Product specification

Status: product contract for the full platform. Milestone 02 implements historical REST candle backfill. Milestone 03 stores those validated candles in PostgreSQL. Milestone 04 streams live trades over WebSocket and does not store them. Milestone 05 aggregates those trades into 1-minute and 5-minute candles in memory and does not store the candles. Milestone 06 deduplicates trades, records gaps, and can repair a bounded hole from REST. Milestone 07 incrementally syncs closed candles, records a checkpoint and a job for each run, and can repeat that on a timer. Milestone 08 builds causal features from stored candles and exports them as a file. Models, the API, and the dashboard described below are not implemented yet.

Source: `Market_Surveillance_ML_Master_Blueprint_2026 (1).pdf` (9 December 2026, v2.0). Where this repository's 18-milestone plan and the blueprint's original 30 milestones differ, the 18-milestone plan decides what is built now. The blueprint remains the source for the product, the data, and the engineering constraints.

The blueprint's original Milestone 01 asked only for this specification. The reorganized Milestone 01 created the Python repository. Milestone 02 downloads Coinbase historical candles. Milestone 03 persists them in PostgreSQL. Milestone 04 collects live trades. Milestone 05 builds live candles from those trades and keeps them in memory. Milestone 06 repairs a bounded hole and can persist the reconciled candle. Milestone 07 schedules incremental catch-up of closed candles and reports freshness separately from completeness. Milestone 08 computes causal features from stored 5-minute candles and exports them as a versioned dataset with an explicit eligibility policy. Durable storage of every raw trade, persisted feature rows, models, the API, and the dashboard remain later work.

## 1. Problem

A technical analyst or an ML engineer who watches liquid markets needs to see unusual price and volume behavior quickly, know when it happened, and inspect the evidence behind an alert. Doing that by hand means downloading data, aligning timestamps, rebuilding candles, guessing which movement matters, and then trying to remember whether a model was trained on a fair time split.

The platform makes one informational decision easier: given public market data with known provenance, is this window unusual relative to recent behavior, which features drove that judgment, does a second method agree, and is the underlying data complete enough to trust the view?

That is a surveillance and model-evaluation problem. It is not a trading decision. The platform does not place orders, rank assets to buy, or claim that an anomaly is fraud, manipulation, or a coming crash.

The value is less manual acquisition, aggregation, and comparison. Every chart and score should be traceable to a source, a time base in UTC, and a model or rule version.

## 2. Users

**Primary user: market analyst.** This person watches BTC-USD and ETH-USD, compares windows of price, returns, and volume, and investigates alerts. Before the platform, they export candles, plot them elsewhere, and eyeball spikes. Afterward, they select a product and a time range, see gaps instead of a smoothed chart, open an alert, and read the score, the threshold, and the features that contributed.

**Secondary user: ML engineer.** This person compares a statistical baseline with Isolation Forest on the same dataset and the same chronological split. Before the platform, experiment settings live in notebooks and are hard to rerun. Afterward, they can point to a dataset version, a feature-set version, parameters, metrics, and an MLflow run, including the limits of those metrics.

Both users also need an operational view: when the last event arrived, whether the collector is connected, and whether a gap was recovered or only marked. That view supports the two users above. It is not a third product persona in version 1.

## 3. User stories

### US-01 — Market overview

As an analyst, I want to compare price, returns, and volume for BTC-USD across two time windows, so I can see when and how behavior changes.

Acceptance criteria:

- I can select the product and the date range.
- The chart uses the stored candles for that selection and stays consistent with those candles.
- The source of the series and the UTC time base are visible.
- Missing intervals stay visible. The chart does not interpolate gaps silently.
- ETH-USD supports the same selection and display once its data is stored.

### US-02 — Detect and explain an anomaly

As an analyst, I want to see the intervals flagged as unusual and the features that contributed to the score, so I can judge the alert instead of trusting a badge.

Acceptance criteria:

- Each score identifies the model or rule version that produced it.
- The alert threshold is the one fixed from training data, not a threshold refit on the window being inspected.
- A timeline shows when alerts occurred.
- An event detail shows the score, the threshold, the feature values used, and the time the score was generated.
- The interface does not claim a cause, a manipulation, or a trading action.

### US-03 — Compare models

As an ML engineer, I want to compare a statistical rule with Isolation Forest on the same data and the same temporal splits, so I can see whether the more complex model earns its complexity.

Acceptance criteria:

- Metrics can be reproduced from a recorded run.
- The run identifies the dataset version, the feature-set version, and the parameters.
- The run is stored in MLflow with the artifacts needed to repeat the comparison.
- The report states what the metrics do not prove, including that unlabeled live anomalies have no real-world F1.
- The baseline result is published even when it matches or beats Isolation Forest.

## 4. Scope of the first version

Version 1 is a local-first surveillance platform for two liquid crypto products. It has six information modules:

| Module | Question it answers |
| --- | --- |
| Live monitor | Which prices, volumes, and conditions were observed in the latest interval? |
| Anomaly radar | Which windows look unusual, with what score, and which features? |
| Market regimes | Which behavioral groups appear, and how stable are they? |
| Historical replay | What could the system have known at a chosen time, without seeing the future? |
| Model lab | Which baseline or model holds up under temporal benchmarks? |
| Operations | When did the last event arrive, and which gaps, errors, or recoveries occurred? |

Version 1 includes:

- Public Coinbase Exchange market data for BTC-USD and ETH-USD.
- Live trade collection while a collector process is running, and historical OHLCV backfill through the REST API.
- 1-minute candles for monitoring and 5-minute aggregates for features, models, and replay.
- Validation, idempotent writes, and gap recovery with explicit provenance.
- Causal features from price, volume, volatility, and BTC/ETH alignment.
- A statistical anomaly baseline and Isolation Forest, compared under chronological splits.
- Gaussian mixture models for descriptive regime analysis, alongside a simple volatility-bucket baseline.
- MLflow tracking of datasets, features, parameters, metrics, and artifacts.
- A FastAPI service and a Streamlit dashboard with Plotly charts.
- PostgreSQL as the system of record.
- Automated tests, Docker Compose for the local stack, GitHub Actions, and a small AWS demonstration.

Version 1 excludes a volatility-forecast model unless a later milestone shows that it beats a naive baseline out of sample. If that comparison is deferred, the deferral is recorded. A forecast that loses to the baseline is still reported.

Milestone 01 implements none of the runtime scope above. It records the contract and creates the package boundaries that later milestones fill.

## 5. Market coverage

The required initial markets are **BTC-USD** and **ETH-USD**.

SOL-USD appears in the blueprint as a possible third market after the feed is checked for availability and stability. It is outside the committed initial pair. It is not part of Milestone 01, and it is not required for the first end-to-end demo.

These products are a public, accessible source for learning streaming and surveillance. They do not stand in for equities, futures, or the whole crypto market.

Candle grid:

- 1-minute bars for live monitoring.
- 5-minute bars for feature engineering, anomaly scores, regime states, and historical replay.

Historical requests follow the exchange page limit of 300 candles and stay inside the published rate limits. The exact protocol and limits are re-checked when ingestion is implemented. The blueprint's current targets are:

- WebSocket: `wss://ws-feed.exchange.coinbase.com`
- REST candles: `https://api.exchange.coinbase.com/products/{product_id}/candles`

Every stored observation carries UTC timestamps. The planned time fields are `event_time`, `received_at`, and `produced_at`, plus a quality flag for the segment.

## 6. Live data versus historical data

Live data and historical data answer different questions and must stay labeled.

**Live path.** A dedicated collector subscribes to Coinbase WebSocket channels while it is running. The ticker channel supplies price context and is not a fixed-interval clock. The heartbeat channel exposes freshness and sequence information so gaps can be noticed. The matches channel supplies trade prints that are aggregated into candles. Heartbeats do not repair gaps. Match messages can be lost, so the live path needs validation and recovery.

**Historical path.** The REST candle endpoint bootstraps history and backfills closed periods, at most 300 candles per request. The REST trades endpoint returns the latest prints, newest first, and is used to fold a recent missing print into a bucket that is still open. It is not a full archive. A candle download cannot be turned back into the missing prints.

Honesty rule from the blueprint: live data exists only while the collector is connected. Closing the laptop, or stopping the EC2 process, stops collection. History rebuilt through REST is marked `backfilled`. It is not presented as a live capture. Later storage also distinguishes estimated values and synthetic fixtures from both live and backfilled observations.

Historical replay answers "what was knowable at time T?" Rolling features and scores in a replay may use only events whose available time is at or before T.

## 7. Anomaly detection and regime detection

There are no reliable public labels for true market abuse. The platform therefore treats anomaly detection as unsupervised scoring plus honest evaluation, not as fraud classification.

**Anomaly detection is the first modeling priority.**

- Baseline: robust rolling z-scores and rules on returns and volume. Thresholds are fixed on the training portion of a chronological split.
- Candidate model: Isolation Forest, fit only on that training portion.
- Output: an anomaly score, the training threshold, and an episode a person can inspect.
- The baseline is a first-class result. A higher alert count is not evidence of a better model.

**Regime detection is the second modeling priority.**

- Baseline: simple volatility buckets.
- Candidate model: a Gaussian mixture fit on features standardized with statistics from the training window.
- Output: descriptive cluster membership and a measure of how stable those assignments are over time.
- A cluster is a description of similar feature windows. It is not a named economic regime and it is not a crisis forecast.

**Forecasting is a stretch goal.** If it is attempted, the baseline is persistence or a causal historical mean, and the candidate is a simple regressor such as ridge or gradient boosting on future-window volatility. The gate is out-of-sample MAE and RMSE on temporal folds. A model that does not beat the baseline is documented as such.

Cross-asset features are limited to BTC-USD and ETH-USD aligned on availability. Order-book imbalance and spread are out of version 1 unless a later milestone proves a stable level-2 stream. They are marked as a possible v2 microstructure extension in the blueprint.

## 8. Data quality and evaluation

Data-quality failures should be visible. A smooth chart built from invented bars is worse than a chart with a gap.

Quality contract now implemented for one bounded run:

- Upserts are idempotent. Importing the same product interval twice does not create a second candle. A different payload for the same candle identity is rejected, and the earlier row stays.
- Timestamps are UTC. Candle intervals are half-open. The product id is always stored.
- Prices and volumes are numeric. Volume is not negative. OHLC values are internally consistent.
- A trade's identity is the product and the exchange trade id. An identical repeat is dropped. A conflicting payload is not applied. An unseen trade can arrive out of order and is still accepted while it remains in the 4096-trade sample.
- A `trade_id` hole is suspected until a heartbeat's `last_trade_id` passes it, or until a reconnect makes the next hole confirmed. A `sequence` jump is not a missing trade.
- A covered minute with no trades is empty. It is not filled with a zero-volume candle.
- Recovery uses recent REST trades only while the bucket is still open, and REST candles for a closed incomplete bucket. If neither source can fill the hole, the interval is stored as unresolved. Nothing is interpolated.
- Live observations, recovered prints, and REST backfill are different provenance values. Estimated and synthetic values remain allowed by the database check and are not produced by this pipeline.
- Raw tick retention stays limited. Durable history is the 1-minute and 5-minute aggregates, plus the in-memory sample of 4096 trades. There is no raw-trade table.
- A complete live observation is not overwritten by a disagreeing REST candle. The disagreement is a conflict.

The recovery demonstration for Milestone 06 is deterministic and does not depend on Coinbase being reachable. `tests/test_quality.py` drops the socket, returns the missing print from a REST fixture, and checks the open candle. The database write is run twice. The second identical write leaves one candle. A conflicting write rolls the quality note back with the candle. A live `marketwatch-quality` run is a separate check against the exchange and can finish with no hole when the socket stayed up.

Incremental catch-up, added in Milestone 07, uses the same candle identity and the same refusal to overwrite a conflicting row. A checkpoint records how far a product and granularity have been processed. It does not claim that every bucket contains a candle. Empty minutes and unresolved minutes stay quality notes. A successful job can still leave unresolved gaps, so operational health and data completeness are reported separately. The scheduler repeats the catch-up in one process. It does not start when the package is imported.

Milestone 08 reconstructs retrospective historical features from the data currently stored in PostgreSQL, including the currently stored quality-note states. Its `available_at` value is the theoretical candle close, not a record of actual receipt or recovery, and `--as-of` restricts candle closing times without restoring the exact historical database state. These artifacts therefore do not claim point-in-time availability or operational leakage prevention. Exact historical availability reconstruction belongs to the historical replay milestone; existing backfill and quality history is not discarded.

Evaluation has separate layers because they measure different things:

| Layer | Minimum metrics | How to read them |
| --- | --- | --- |
| Data pipeline | Freshness, gap rate, duplicate count, recovery time | Reliability of the feed and the jobs. Not model quality. |
| Unsupervised anomaly scores | Alerts per day, episode length, stability, threshold sensitivity | Behavior of a score without ground truth. Not a real-world F1. |
| Synthetic injection | Precision and recall on injected cases, detection delay | Response to constructed scenarios. The report says "synthetic only". |
| Regimes | Transition rate, cluster persistence, feature profile | Descriptive structure. Not an economic label. |
| Optional forecast | MAE, RMSE, skill versus a naive forecast, temporal folds | Out-of-sample error only. |

Anti-leakage protocol for every model comparison:

- Splits are strictly chronological: train, then validation, then holdout. There is no random row split.
- Rolling features use only events known before the score time, including publication delay where that delay exists.
- Scalers, feature selection, and thresholds are fit on the training portion of the fold.
- Thresholds may be chosen on validation. The holdout split is consulted once for the final selection.
- Synthetic tests record the injected events, seed, magnitude, duration, base data, and likely distortions.
- At least two different periods are compared. Weaker periods are reported with the stronger ones.

The ML success gate is a reproducible comparison against a strong baseline, with honest metrics and stated limits. The blueprint deliberately sets no target such as "precision = 95%". This repository will not publish fabricated financial metrics or benchmark numbers.

## 9. Non-goals and limitations

Excluded from the product:

- Order entry, broker connections, wallet connections, and trading-account credentials.
- Investment recommendations, return promises, and position sizing.
- Claims that the system can predict a crash with certainty.
- Claims that an anomaly is fraud, manipulation, or a proven market-abuse case.
- Agents, retrieval-augmented generation, and LangGraph. Those belong to a separate project and are outside this repository.
- Silent repair of missing data, including interpolation that hides a gap.
- Unlimited storage of every tick.
- A public PostgreSQL instance, or a cloud demo that trains models on a 1 GiB `t3.micro` alongside a live feed, the database, the dashboard, and MLflow.

Limitations a reader of the demo must be able to say out loud:

- Coverage starts with two Coinbase products, not the market as a whole.
- Live history has holes for every period when the collector was off.
- REST backfill is history reconstructed later, with different provenance from a live capture.
- Unsupervised scores can flag unusual windows and can also flag ordinary noise. Without labels, false-alarm rate on real abuse is not measurable.
- Regime labels are cluster ids plus a feature profile.
- The cloud lab, when it exists, is a small single-machine demonstration with a stated budget ceiling. The blueprint's proposed additional AWS budget alarm is 20 USD. That figure is a ceiling to watch, not a cost estimate and not a spend authorization implemented here.

## 10. Ninety-second recruiter demo

This is the target script for the finished platform. Milestone 01 can explain the script. It cannot execute it.

| Seconds | What the presenter does | What the reviewer should see |
| --- | --- | --- |
| 0–15 | Open the market overview. | The latest BTC-USD observation, its UTC timestamp, the source, and whether the collector is fresh or stale. |
| 15–35 | Select BTC-USD or ETH-USD and a historical window. | Price, volume, and volatility for that window. Any missing minutes remain gaps. |
| 35–55 | Open one alert. | The score, the training threshold, the feature values, the generation time, and the baseline score on the same window. No causal or trading claim. |
| 55–75 | Start a historical replay at a chosen time, then open the model benchmark. | Replay hides later events. The benchmark shows the statistical rule and Isolation Forest with dataset, feature, and parameter identity, plus the MLflow run. |
| 75–90 | Open operations, then name the limits. | Last event time, known gaps, and health of the API and database. The presenter states that scores are not fraud labels and that live data stops when the collector stops. |

A reviewer can also be shown the test suite and the API documentation in that last window if the operations page is already healthy. The demo fails if any number on screen cannot be traced to stored data or a recorded experiment.
