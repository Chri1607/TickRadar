# Market Surveillance

Market Surveillance is a platform for watching public cryptocurrency markets, building OHLCV series, and comparing anomaly and regime signals with reproducible evidence.

It is a surveillance and machine-learning engineering project. It does not place trades, connect to a brokerage, or recommend investments.

The product contract is in [docs/product-spec.md](docs/product-spec.md). The target system and the current boundaries are in [docs/architecture.md](docs/architecture.md). Both documents follow `Market_Surveillance_ML_Master_Blueprint_2026 (1).pdf`.

## Problem and value

Analysts and ML engineers spend their time collecting candles, aligning clocks, and arguing about whether a spike was real. The platform is meant to reduce that manual work.

A user should be able to see price, volume, and volatility for BTC-USD or ETH-USD, inspect an anomaly score and the features behind it, compare a statistical baseline with Isolation Forest on a chronological split, and tell live captures apart from REST backfill. Gaps stay visible. Scores are not labeled as fraud.

## Planned features

The first product version is planned to include:

- Coinbase Exchange public data for BTC-USD and ETH-USD.
- A WebSocket collector for live trades and a REST client for historical candles and targeted recovery.
- 1-minute monitoring candles and 5-minute aggregates for models and replay.
- Validation, deduplication, and gap recovery with explicit provenance.
- PostgreSQL storage for candles, features, scores, regimes, and collector runs.
- Causal feature engineering.
- A statistical anomaly baseline, Isolation Forest, and Gaussian mixture regime analysis.
- MLflow experiment tracking and temporal evaluation, including synthetic injection tests that are labeled as synthetic.
- A FastAPI service and a Streamlit dashboard with Plotly charts.
- Docker Compose, pytest, GitHub Actions, and a small AWS lab deployment.

SOL-USD is a possible later addition after the feed is shown to be stable. Volatility forecasting is a stretch goal and must beat a naive baseline out of sample before it is treated as part of the product.

## Technology stack

| Concern | Choice in this milestone | Planned for later milestones |
| --- | --- | --- |
| Language | Python 3.12, with 3.13 allowed | Same interpreter window |
| Packaging | `uv`, `pyproject.toml`, `uv.lock` | Runtime libraries added when code imports them |
| Quality | pytest, Ruff | Broader unit, integration, and failure tests |
| Market data | `httpx` for historical REST candles | `websockets` and Pydantic are still later |
| Series and models | pandas and NumPy for feature engineering | SciPy, scikit-learn, MLflow |
| API and database | SQLAlchemy, psycopg, Alembic, PostgreSQL 17 | FastAPI and Uvicorn are still later |
| Dashboard | Not installed | Streamlit, Plotly |
| Delivery | Not installed | Docker Compose, GitHub Actions, EC2 and EBS |

Python 3.12 is pinned in `.python-version`. The default `python` on a workstation may be newer. Use `uv` so the project does not follow that default. Python 3.14 is outside `requires-python` because the blueprint standardizes on 3.12 or 3.13 for the scientific stack.

## Architecture summary

The codebase is a modular monolith. The `marketwatch` package contains the working ingestion, aggregation, quality, persistence, sync, and feature code. Models, evaluation, API, and dashboard packages reserve space for later milestones.

```text
src/marketwatch/
  ingestion/      Historical REST candles and the live WebSocket trade feed
  aggregation/    1-minute and 5-minute candles built from live trades
  quality/        deduplication, gap tracking, and bounded recovery
  database/       PostgreSQL models, repositories, Alembic migrations
  features/       causal feature transforms
  models/         baseline, Isolation Forest, GMM
  evaluation/     temporal splits and scorecards
  api/            FastAPI
  dashboard/      Streamlit and Plotly
  services/       incremental sync, scheduler, and status
```

Later, the collector and the training jobs will be separate processes started from this same package. The dashboard will call FastAPI, and FastAPI will read PostgreSQL. The browser will not connect to the database, and an HTTP request will not start the collector or fit a model.

```mermaid
flowchart LR
  feed["Coinbase WS and REST"] --> collector["Collector and validation"]
  collector --> db[("PostgreSQL")]
  db --> jobs["Features and model jobs"]
  jobs --> db
  browser["Browser"] --> dash["Streamlit"]
  dash --> api["FastAPI"]
  api --> db
```

That diagram is the target system. The running pipeline is below. Model jobs, FastAPI, and Streamlit are not running. Details are in [docs/architecture.md](docs/architecture.md).

```mermaid
flowchart TB
  rest["Coinbase REST candles"] --> sync["Incremental sync"]
  ws["Coinbase WebSocket"] --> quality["Quality and recovery"]
  quality --> rest
  ws --> agg["In-memory 1m and 5m candles"]
  sync --> db[("PostgreSQL")]
  quality --> db
  schedule["Scheduler"] --> sync
  status["Status command"] --> db
  db --> features["Feature dataset (CSV + metadata)"]
```

## Current implementation status

Milestone 08 — feature engineering — is the latest implemented slice.

Implemented:

- The `marketwatch` package layout, lockfile, pytest, and Ruff.
- The product specification and the architecture description.
- A public REST client for `GET /products/{product_id}/candles` and the recent-trades route.
- Validation, pagination, deduplication, and local backfill snapshots for BTC-USD and ETH-USD at 60-second and 300-second granularity.
- PostgreSQL storage for markets, candles, ingestion jobs, quality notes, and sync checkpoints, including Alembic migrations.
- A public WebSocket collector for individual BTC-USD and ETH-USD trades, with bounded reconnects.
- An in-memory aggregator that folds those trades into 60-second and 300-second candles.
- A bounded quality pass: trade identity, gap notes, one REST repair, reconciliation, and an optional database write.
- Incremental sync of closed 60-second and 300-second candles, a per-series checkpoint, a single-process scheduler, and a status report.
- Causal feature engineering from stored candles: price, volatility, volume, and BTC/ETH cross-asset features, an explicit eligibility policy, and a reproducible CSV dataset with JSON metadata.

Not implemented, and not claimed as working:

- A durable raw-trade table. Recent prints stay in a bounded in-memory sample.
- Persisted feature rows, scores, and regimes. Features are exported as a file; the proposed `features_5m` table is not created.
- Statistical models, Isolation Forest, Gaussian mixtures, and MLflow.
- FastAPI endpoints and the Streamlit dashboard.
- Docker, GitHub Actions, and AWS deployment.

No market metrics or model benchmarks are published, because none have been measured.

The blueprint originally splits delivery into 30 small milestones. This repository groups that work into 18 larger milestones:

1. M01–M04 — foundations and data ingestion.
2. M05–M07 — data pipeline and reliability.
3. M08–M12 — machine learning and MLOps.
4. M13–M15 — backend and dashboard.
5. M16–M18 — infrastructure, CI/CD, and production readiness.

## Local setup

Commands below are for Windows PowerShell. They do not require an API key. The historical downloader does not read `.env`.

Install `uv` if it is not already available, then open a new PowerShell window so `uv` is on `PATH`. The installer places it in `%USERPROFILE%\.local\bin`. For the current window only:

```powershell
$env:Path = "$env:USERPROFILE\.local\bin;" + $env:Path
```

From the repository root:

```powershell
uv python install 3.12
uv sync
uv run python -c "import marketwatch; print(marketwatch.__version__)"
```

`uv sync` creates `.venv`, installs the locked dependencies, including `httpx`, `websockets`, pandas, and NumPy, and installs this project in editable mode. The import prints `0.0.1`.

`httpx` was added with `uv add httpx`. That command updates both `pyproject.toml` and `uv.lock`. A fresh clone only needs `uv sync`.

Optional copy of the environment template. The historical downloader does not read `.env` and does not need an API key:

```powershell
Copy-Item .env.example .env
```

Do not commit `.env`.

## Historical candles

The downloader calls the public Coinbase Exchange REST API:

`GET https://api.exchange.coinbase.com/products/{product_id}/candles`

No API key is sent. Each returned row is `[timestamp, low, high, open, close, volume]`. The client turns that into a `Candle` whose provenance is always `backfill`. These are exchange-built candles. The `aggregation` package does not rebuild them from trades.

The requested interval is half-open: `[start, end)`. Both ends are required, timezone-aware, and whole UTC seconds. A candle is kept only when its bucket start is inside that interval. Coinbase can also return one candle before `start`; that row is counted as dropped and is not saved. Minutes with no trades are omitted by the exchange. The snapshot lists those bucket starts in `missing_timestamps` and does not invent prices for them.

Pagination stays inside the official 300-candle cap. Each request covers at most 299 buckets, leaving room for the extra preceding candle. A six-hour, one-minute range is 360 buckets, so it takes two requests. The default cap is 8 requests, and the hard cap is 24. One-minute data at the hard cap is about five days, not an open-ended archive. Pages are 0.25 seconds apart. Connection failures, timeouts, HTTP 429, and HTTP 5xx are retried at most 3 times with exponential backoff and jitter. A numeric `Retry-After` header sets the delay, capped at 30 seconds. HTTP 4xx responses other than 408 and 429, invalid JSON, and malformed candles are not retried.

Successful downloads are written under `data/raw/coinbase/`, which is gitignored. A directory output produces a name such as `BTC-USD_60s_20261209T140000Z_20261209T160000Z.json`. Pass a path ending in `.json` to choose the file name. The document records the source, product, requested interval, granularity, retrieval time, candle count, missing buckets, and `provenance: backfill`.

Short examples, each small enough for one request:

```powershell
uv run marketwatch-history --product BTC-USD --start 2026-12-09T14:00:00Z --end 2026-12-09T16:00:00Z --granularity 60
uv run marketwatch-history --product ETH-USD --start 2026-12-09T14:00:00Z --end 2026-12-09T20:00:00Z --granularity 300
```

Use an end time that is already in the past. The same command through the module is `uv run python -m marketwatch.ingestion`.

The summary prints the product, candle count, first and last timestamps, granularity, missing-interval count, output path, and `Provenance: backfill`.

Known limits of this historical feed:

- It is not a live stream. Closing the program stops collection, and nothing is recorded while it is stopped.
- Empty trade minutes never appear as candles. A gap in the file is a missing bucket, not a zero-volume bar we created.
- The in-progress minute can be incomplete. End the request on a completed minute.
- Coinbase asks callers not to poll historical rates frequently. This command is a manual backfill, not a scheduler.
- Supported granularities in this milestone are 60 and 300 seconds, even though the exchange also offers larger buckets.
- Supported products are BTC-USD and ETH-USD.
- JSON snapshots stay on disk under `data/raw/coinbase/`. `--persist database` is what writes PostgreSQL.

`--persist` chooses where the validated candles go:

- `json` is the default. It writes the snapshot and does not open PostgreSQL.
- `database` stores candles and an ingestion job. It does not write a snapshot.
- `both` writes the snapshot and the database.

## PostgreSQL

Local PostgreSQL is a Docker Compose service with a named volume and a health check. The port is published on `127.0.0.1`. `POSTGRES_PORT` selects the host port and defaults to 5432. The password in `.env.example` is only for that local database.

```powershell
Copy-Item .env.example .env
docker compose up -d --wait
uv run alembic upgrade head
```

`alembic` reads `DATABASE_URL`. The application also reads a local `.env` file without overriding variables already set in the shell. `uv run alembic downgrade base` removes the tables this migration created.

Store a small download and keep the JSON snapshot as well:

```powershell
uv run marketwatch-history --product BTC-USD --start 2026-12-11T13:00:00Z --end 2026-12-11T13:30:00Z --granularity 60 --persist both
```

Running that command again inserts no second copy of an identical candle. A candle with the same market, granularity, and bucket time but different prices is rejected, and the earlier row stays as it was. The candle write and the job's success update share one transaction, so a rejected batch is not partially committed. The job row itself is committed first as `running`, then marked `succeeded` or `failed`.

Useful checks:

```sql
SELECT m.product_id, c.bucket_time, c.open, c.close, c.volume, c.provenance
FROM candles AS c
JOIN markets AS m ON m.id = c.market_id
WHERE m.product_id = 'BTC-USD'
  AND c.granularity_seconds = 60
  AND c.bucket_time >= TIMESTAMPTZ '2026-12-11T13:00:00Z'
  AND c.bucket_time < TIMESTAMPTZ '2026-12-11T13:30:00Z'
ORDER BY c.bucket_time;

SELECT id, status, received_count, persisted_count, missing_count, error_detail
FROM ingestion_jobs
ORDER BY id;
```

The schema is `markets`, `candles`, and `ingestion_jobs`. Candle identity is unique on market, granularity, and bucket timestamp. Prices and volume are PostgreSQL `NUMERIC`. Timestamps are `timestamptz`.

`uv run pytest` includes those database tests. They need the Compose database on `127.0.0.1:5432`. Each session creates uniquely named test databases and removes only those databases during teardown. They do not call Coinbase.

## Live trades

`marketwatch-live` opens the public Coinbase Exchange WebSocket. It does not send an API key. The URL is `wss://ws-feed.exchange.coinbase.com`. The subscribe message asks for the `matches` and `heartbeat` channels. `matches` carries trade prints. `heartbeat` arrives about once a second and shows that the socket is still alive. Heartbeats are not trades, and they do not replace a missed print. The ticker channel is not subscribed: it is a price quote, not a trade.

REST and WebSocket answer different questions. REST returns a bounded page of exchange-built candles when you ask for it. WebSocket keeps a connection open and pushes each new trade. A candle is one OHLCV bucket. A live `Trade` is one print, with its own trade id, maker side, exchange time, and local receive time.

`side` is the maker order side, as Coinbase defines it. `sell` means the resting order was a sell, so the incoming taker bought. `buy` means the resting order was a buy, so the taker sold. The collector does not flip that value.

The first trade frame after subscribe can be `last_match`. That is the latest trade Coinbase already knew about. It is still validated as a trade, and it can be older than the connection.

Asyncio fits this loop because one task is waiting: the next frame, the liveness deadline, or a request to stop. The collector does not start a thread per product.

Connection lifecycle:

1. Connect. The opening handshake uses the 5-second connect timeout, or the time left in `--duration` when that is shorter.
2. Send one subscribe frame for the selected products, under the same remaining budget.
3. Read JSON frames until a trade is valid, a frame is ignored or rejected, or the socket fails.
4. If the socket closes, the open times out, or no frame arrives for 30 seconds, wait with exponential backoff and jitter, then connect and subscribe again. The wait is also cut short when the duration deadline is reached.
5. Stop when the event count or duration is reached, when Ctrl+C arrives, when Coinbase sends an `error` frame, or when the reconnect bound is exhausted.

A normal duration stop is not a connection failure. After the deadline, closing the socket can still take up to 5 seconds while the close frame is acknowledged. That close wait is not part of `--duration`.

The default bound is 5 reconnects after the original session. The wait starts at 0.5 seconds, doubles, and stops growing at 8 seconds. A quarter of the wait is random jitter. An exchange `error` frame is not retried. A bad WebSocket address is not retried. A handshake rejection is retried until the reconnect bound. One malformed trade is counted and skipped. The next frame is still read. `NaN` and infinite durations, timeouts, and backoff values are rejected before the socket opens.

The subscription is confirmed only when Coinbase lists both `matches` and `heartbeat` for every product this collector requested. An empty confirmation is rejected. A trade can arrive before that confirmation. After a reconnect the confirmation is cleared until the new session confirms it. A trade for a product this process did not request is rejected, even when MarketWatch supports that product.

Events can be missing for the whole time the socket is down. The collector does not download those trades from REST, and it does not promise that every print is delivered once. Match messages share Coinbase's product sequence with order-book messages, so a jump in `sequence` is not treated as a lost trade. `trade_id_gaps` counts how many times the next trade id jumped forward by more than one. It is the number of gap occurrences, not the number of missing ids. The per-product high-water mark never moves backward: an older or duplicate id is counted as out of order and does not lower the mark. Nothing is fetched to fill the hole.

Validated trades are not inserted into `candles` and are not written to a new table. Raw-trade storage belongs with the later pipeline milestones. PostgreSQL is unchanged by this command.

## Streaming candles

`marketwatch-aggregate` uses the same public WebSocket feed, then folds each validated trade into candles. A trade is one print. A candle is the OHLCV of the prints whose exchange timestamps fall in one UTC bucket. The bucket is half-open: the start is included and the end belongs to the next candle. The exchange timestamp chooses the bucket. `received_at` only says when this process saw the frame.

The open is the price of the earliest trade in `(exchange_time, trade_id)` order. The close is the price of the latest. The high and low are the extremes. Volume is the sum of the sizes, kept as `Decimal`. BTC-USD and ETH-USD, and the 60-second and 300-second grids, each keep their own open bucket. The bucket does not store the trades. A minute with no trades is left empty. Empty minutes are not invented for a quiet product.

A trade is applied to every requested granularity or to none of them. If the 60-second series has already closed that minute, the same trade is not folded into the still-open 5-minute candle. `Late trades` counts each rejected trade once. `Series rejections` counts how many series classified it as late. With that rule, a 5-minute candle matches the 1-minute candles built from the trades that were accepted, not every print the exchange sent. An emitted candle is not reopened.

A candle is `final` only when one subscribed socket session covered that bucket from its start, the session did not drop while the bucket was open, and the bucket end was reached on the observation clock. `final` means an uninterrupted local observation window. It does not mean the exchange delivered every print. Coverage starts when the subscribe frame is sent and the subscription is confirmed, not when the process starts. A bucket is `partial` when the socket or the subscription came up after the bucket began, a reconnect interrupted it, a `last_match` predates the current session, or the run stopped before the end. A reconnect also keeps a newly opened bucket partial when that session started after the bucket began. Partial candles are not written to PostgreSQL.

The local clock can close a minute before a delayed exchange event for that minute arrives. The event is then late for every granularity, and nothing is fetched to repair it. The same clock moves the watermark for idle products, so an old first trade cannot open a candle for an interval that has already ended. The current interval stays eligible. Quiet buckets are emitted when the next trade arrives, or when the run stops. The stop time is taken before the socket close, so a slow close handshake cannot turn an open bucket into a final candle. Closing the socket after `--duration` can still take up to 5 seconds. That wait is not part of the observation window.

The command does not keep every emitted candle. `on_candle` receives each one, and the returned history is empty unless a caller asks to retain a fixed number of the most recent observations. The CLI only prints them. `marketwatch-aggregate` does not deduplicate trades and does not call REST to fill a hole. That work is `marketwatch-quality`.

```powershell
uv run marketwatch-aggregate --product BTC-USD --product ETH-USD --granularity 60 --granularity 300 --duration 150
uv run marketwatch-aggregate --product BTC-USD --granularity 60 --max-events 5
```

The summary prints the trade count, final and partial candles, any bucket still active, late trades, series rejections, provenance `live`, and the shutdown status. Shutdown is `completed` only when the bounded run finishes. Cancellation is `interrupted`. A connection failure, a protocol failure, and an unexpected consumer error keep their own status and are not reported as completed. Candle lines are printed when a bucket closes. Individual trades are not logged.

```powershell
uv run marketwatch-live --product BTC-USD --product ETH-USD --duration 20
uv run marketwatch-live --product BTC-USD --max-events 5
```

The same entry point is `uv run python -m marketwatch.ingestion.live`. Omit both limits to run until Ctrl+C. The summary prints the products, whether the subscription was confirmed, trade count, ignored frames, rejected frames, reconnects, trade-id gaps, and shutdown status. Up to three example trades are printed. Normal execution does not log every trade.

## Data quality and recovery

`marketwatch-quality` uses the same public WebSocket feed as `marketwatch-aggregate`. It adds a deduplicator, a gap tracker, and one repair pass. It does not start a second socket and it does not schedule a later job. Reconnects stay inside `CoinbaseTradeFeed`.

A trade's identity is `(product_id, trade_id)`. The deduplicator remembers at most 4096 trades. An identical repeat is dropped, so it does not add volume or a trade count. The same identity with a different price, size, time, or side is a conflict and is not applied. A high-water mark is not the deduplicator: a print this process has not seen can arrive after a newer id. When the map is full, the oldest identity is forgotten. A later repeat of that forgotten identity can be accepted again. Those 4096 trades are the bounded raw sample. They are not written to a trades table.

A forward jump in `trade_id` is only a suspected hole. A heartbeat whose `last_trade_id` has reached the missing id confirms it, and a heartbeat ahead of the last seen trade opens that trailing range. Confirmation means the exchange assigned the ids. It does not mean the prints are permanently lost. The first heartbeat before any trade is a baseline, not a gap. A reconnect arms each product separately, so a BTC trade cannot clear ETH's arm. The interruption time is the session end, not the time of the next trade. A jump in the match `sequence` is not a missing trade. Recovering one id shrinks or splits the range. The other ids stay open, and the original span is kept on each piece. At most 32 active ranges are tracked. A covered minute with no open hole is empty. A suspected, confirmed, or unresolved hole keeps the bucket from being classified complete. `final` still means one subscribed session watched the bucket from its start through its end.

Recovery has two sources, and they are not interchangeable:

- `GET /products/{product_id}/trades` returns the latest prints, newest first. `CB-AFTER` walks toward older pages. Each call stops at 3 pages of 100, and the whole run stops at 6 trade pages. A print is folded into a candle only while that bucket is still open. The same ids are not requested again. This route is not a historical archive.
- `GET /products/{product_id}/candles` can replace a closed incomplete bucket. Those rows stay `backfill`. They do not reconstruct the missing prints, and they do not mark the trade-id range recovered. The run stops at 4 candle requests.

REST runs in a worker thread so the event loop stays responsive. A failed request is recorded on the report and does not fail the socket. Cancelling the wait does not cancel the HTTP call already running in that thread.

A closed bucket is rebuilt only when the id before the first print is known and falls in an earlier bucket, the ids inside the bucket are contiguous, and the next id falls in a later bucket or the heartbeat says no later id exists. A missing edge, an internal hole, a conflicting duplicate, or an evicted neighbor leaves the rebuild undone. The REST candle or an unresolved note is used instead. A recovered print that was not applied does not change the candle's provenance. Applied recovered provenance is kept even after the deduplicator forgets that print.

When a live candle, a recovered candle, and a REST candle overlap, the rule is:

1. A complete live observation with no confirmed hole is kept. A different REST candle is a conflict and is not written over it.
2. A recovered candle is kept only when the print evidence above is complete. A different REST candle is a conflict.
3. A partial, interrupted, incomplete, or missing bucket is replaced by the REST candle. The partial live candle is not stored as complete history.
4. Anything left is unresolved.

`--persist` writes that decision in one transaction. Identical candles, including provenance, are a no-op. The same OHLC with a different provenance is a conflict. The stored row stays. `CandleConflictError` rolls the batch back, and a following transaction stores a conflict note so the failure remains visible. The JSON report includes the decisions either way. One writer is assumed. `quality_gaps` rejects a trade-id note whose end is before its start. Run `uv run alembic upgrade head` before the first persist. Revision `0002_quality` adds `recovered` and `quality_gaps`. Revision `0003_quality_bounds` adds the range check. Downgrade of `0002_quality` refuses to run while a `recovered` candle exists. `--max-events` or `--duration` is required.

```powershell
uv run marketwatch-quality --product BTC-USD --granularity 60 --max-events 5
uv run marketwatch-quality --product BTC-USD --product ETH-USD --granularity 60 --granularity 300 --duration 150
uv run marketwatch-quality --product BTC-USD --granularity 60 --duration 60 --no-recover
uv run marketwatch-quality --product BTC-USD --granularity 60 --duration 60 --persist --report data/quality-report.json
```

`--max-events` or `--duration` is required by the feed. `--recover` is the default. `--no-recover` only reports holes. `--report` writes the JSON summary beside the printed counters. The simulated disconnect is not a CLI flag. It is `tests/test_quality.py`: a scripted socket drops one trade id, the REST fixture returns that print, and the open candle volume includes it. The same file runs the database write twice and checks that a conflicting second write rolls back.

The printed counters mean:

| Counter | Meaning |
| --- | --- |
| Received | Valid trade frames, including duplicates |
| Accepted | Live frames the deduplicator accepted |
| Applied | Accepted live frames that were folded into a candle |
| Late trades | Accepted live frames whose bucket was already closed |
| Recovered trades | Recovered prints that were actually applied |
| Closed recovered | Recovered prints that were not applied because the bucket was closed |
| Rejected | Frames the parser refused |
| Duplicates | Same product and trade id, same price, size, time, and side |
| Trade conflicts | Same identity with a different payload |
| Candle conflicts | A kept candle and a REST candle that disagree |
| Trade-id gaps | Confirmed or unresolved id ranges, not sequence jumps and not the count of missing ids |
| Resolved trade-id gaps | Ranges whose ids were all accounted for. A REST candle does not increment this |
| Suspected gaps | Ranges a later heartbeat or reconnect has not confirmed |
| Missing intervals | Partial, incomplete, interrupted, or missing buckets |
| Empty intervals | A covered minute with no open hole. Not a gap |
| Recovery attempts | Trade pages plus candle requests, inside the run budget |
| Recovered intervals | Buckets rebuilt from proven prints |
| Repaired intervals | Buckets replaced by a REST candle |
| Unresolved intervals | Candle decisions left open, plus trade-id ranges that stayed unresolved |
| Final / partial | Aggregator observation windows. Final is not lossless delivery |

## Incremental sync and status

`marketwatch-sync` downloads only closed candles the checkpoint does not yet cover, plus a small overlap. The default overlap is 2 buckets. The lookback defaults to 120 minutes and cannot exceed 1440. It sets the initial range when no checkpoint or `--since` exists and bounds the search for older gaps. The open bucket is not stored. Run `uv run alembic upgrade head` first. Revision `0004_sync_checkpoints` adds the checkpoint table and the job columns. Revision `0005_gap_evidence` adds `last_attempt_at` and `conflict_kind` to quality notes. Initial `--since` must align with the requested UTC bucket size. Lookbacks round down to the start of the containing bucket.

A checkpoint is one row per product and granularity. `covered_until` is the exclusive end of the interval that was fetched and recorded. It advances only in the same transaction as the candles and the quality notes, and only forward. It is not the latest candle time. Only independent evidence such as a covered live interval without trades establishes `empty`. A missing REST candle without such evidence stays unresolved. The sync output separates confirmed `empty` intervals from `missing` buckets. A failed candle transaction leaves the checkpoint unchanged. Recording a failure requires a working database.

Repeating a run is safe. Identical candles are skipped. The same OHLCV from a different provenance is recorded as a conflict and skipped, so the overlap does not roll the batch back. Different OHLCV fails that series and does not change the stored row. A REST candle does not close a trade-id gap. Up to 8 unresolved candle buckets inside the lookback can extend the range after `--gap-retry-seconds` (default 900). Unsuccessful dedicated attempts restart the wait from `last_attempt_at`, preserving `detected_at`. Forward progress, normal overlap and contiguous downloads can encounter gaps independently of this delay.

The scheduler is one thread in this process, so its cycles cannot overlap. A second process exits with code 2 while PostgreSQL advisory lock 714071 is held. That lock does not fail another process's running job. After a crash the old `running` row stays until someone inspects it. A failed cycle does not cancel later cycles. Transient Coinbase and candle transaction errors are retried up to `--max-retries` extra times (default 2, maximum 8) inside the job. Retryable HTTP responses respect a valid `Retry-After` up to 30 seconds with the default client. Importing the package does not start the loop.

`marketwatch-status` reads the database. The product and granularity flags check for missing checkpoints across the specified combinations. An omitted dimension includes all its supported values when the other is supplied. Job history, freshness listings, health and quality counts remain global. Health uses the latest incremental job per series, independently of backfills. `processed_coverage_complete` requires a checkpoint, no open gaps and no OHLCV or unclassified conflicts. Provenance-only conflicts are counted separately. `requested_series_covered` is null without a selection and false if any requested checkpoint is missing. In the latter case `data_complete` is always false. `--limit` accepts 1 through 1000 recent jobs. Database read failures exit 1 and configuration errors exit 2. A fresh successful job can still sit next to unresolved gaps. Freshness is the age of the checkpoint. The latest stored candle is labeled separately. `--json` prints the same report. Exit 0 means the report was read, not that history is complete.

```powershell
uv run marketwatch-sync --product BTC-USD --granularity 60 --since 2026-12-13T14:00:00Z
uv run marketwatch-sync --product BTC-USD --granularity 60 --lookback-minutes 120
uv run marketwatch-sync --product BTC-USD --product ETH-USD --granularity 60 --granularity 300 --schedule --interval 60 --max-cycles 2
uv run marketwatch-status
uv run marketwatch-status --json
uv run marketwatch-status --product ETH-USD --granularity 300
```

`--product` is required. Repeat it for both markets. Repeat `--granularity` for 60 and 300; the default is 60. `--schedule` repeats until Ctrl+C or `--max-cycles`. Without `--schedule` the command runs once. A series failure exits 1. A missing database URL, a bad `--since`, or a busy lock exits 2. Ctrl+C exits 130.

## Feature engineering

A candle says what happened in one bucket. A model needs to know whether that bucket was unusual, which means comparing it with what came before: how large the move was relative to recent volatility, whether volume was high for the time of day, whether BTC-USD and ETH-USD moved together. Raw prices also make poor model inputs because they trend and differ by orders of magnitude between assets. Feature engineering in MarketWatch is the step that turns stored candles into those comparisons, one row per market and bucket, using only information that existed when the bucket closed.

`marketwatch-features` reads PostgreSQL and writes a CSV dataset plus a JSON metadata file. It does not call Coinbase, does not write to the database, and does not fit a model.

```text
PostgreSQL candles + quality_gaps          features/loader.py   (read-only)
  -> one regular UTC grid per product      features/prepare.py  (no fill, no invented candle)
  -> trailing-window features              features/compute.py  (pure pandas/NumPy)
  -> eligibility per row                   features/validate.py
  -> CSV + metadata.json                   features/dataset.py, features/cli.py
```

The analytical granularity is 300 seconds. 60 seconds is accepted for compatibility; windows are counted in buckets, so their durations shrink with it. The short window is 12 buckets (one hour at 300 seconds) and the long window is 72 buckets (six hours). Those values belong to feature set version `1` and are not command-line options.

### Features

`C`, `H`, `L`, `V` are a bucket's close, high, low, and volume. `r_t = ln(C_t / C_{t-1})`. "Prior" windows end at `t-1` and do not contain the current bucket. Every other window ends at `t` and contains it.

| Feature | Definition | Units | Lookback (buckets) |
| --- | --- | --- | --- |
| `log_return` | `ln(C_t / C_{t-1})` | log return per bucket | 2 |
| `pct_return` | `C_t / C_{t-1} - 1` | fraction per bucket | 2 |
| `abs_log_return` | `\|r_t\|` | log return per bucket | 2 |
| `hl_range` | `H_t - L_t` | USD | 1 |
| `log_hl_range` | `ln(H_t / L_t)` | log ratio | 1 |
| `close_to_median_12` | `ln(C_t / median(C_{t-11..t}))` | log ratio | 12 |
| `return_std_12` | sample std (ddof 1) of `r_{t-11..t}` | log return per bucket | 13 |
| `realized_vol_12` | `sqrt(sum r_i^2, i = t-11..t)` | log return per hour, not annualized | 13 |
| `return_robust_z_72` | `(r_t - median(R)) / (1.4826 * MAD(R))`, `R = r_{t-72..t-1}` | robust std devs | 74 |
| `volume` | `V_t` | base asset (BTC or ETH) | 1 |
| `volume_mean_12` | `mean(V_{t-11..t})` | base asset | 12 |
| `volume_median_prior_72` | `median(V_{t-72..t-1})` | base asset | 73 |
| `relative_volume_72` | `V_t / volume_median_prior_72` | ratio, 1 = typical | 73 |
| `log_volume_z_72` | `(ln(1+V_t) - mean(P)) / std(P)`, `P = ln(1+V_{t-72..t-1})` | std devs | 73 |
| `btc_eth_return_corr_72` | Pearson correlation of BTC and ETH `r` over `t-71..t` | -1 to 1 | 73 |

The lookback is the span from the oldest bucket read through the current row. The longest is 74 buckets, so a row needs 73 earlier buckets of history.

Small worked example: closes 100, 110, 99 give `pct_return` 0.10 then -0.10, and `log_return` `ln(1.1) = 0.0953` then `ln(0.9) = -0.1054`. The log returns add up to `ln(99/100)`; the percentage returns do not. With prior volumes 1, 2, 3, 4 and a current volume of 10, `volume_median_prior` is 2.5 and `relative_volume` is 4.0.

Conventions worth stating:

- `realized_vol_12` is not demeaned and not annualized. `return_std_12` is demeaned. Over one hour of five-minute returns the two are close; they diverge when the window trends.
- `return_robust_z_72` and `log_volume_z_72` compare the current bucket with a reference that excludes it. A single extreme bucket therefore cannot inflate the spread it is measured against. `volume_mean_12` and `return_std_12` include the current bucket and describe the recent state.
- `1.4826 * MAD` estimates a standard deviation for normally distributed data. A zero MAD gives an undefined score, not an infinite one.
- The log in `log_volume_z_72` tames volume's heavy right tail. `ln(1+V)` keeps a zero-volume bucket defined.
- `btc_eth_return_corr_72` is the same value on the BTC-USD and ETH-USD rows for a bucket. It exists only when both markets are requested.
- No buy/sell volume, order-book imbalance, or spread features exist. The stored candles do not carry that information.

### Timestamps and causality

`bucket_start` is the start of the half-open bucket `[bucket_start, bucket_start + granularity)`. `available_at = bucket_start + granularity` is the candle's theoretical close time; it is not an observed receipt or recovery timestamp. A row reads only candles whose bucket starts are at or before its own.

M08 produces retrospective, reconstructed historical features from the data currently stored in PostgreSQL. Current quality-note states can have been recorded after the historical observation or after `--as-of`. `--as-of` restricts candle closing times; it does not restore the exact database state that existed then. Exact historical availability reconstruction is deferred to the historical replay milestone.

How future candle buckets and centered windows are kept out:

- Every rolling window is trailing (`rolling(..., center=False)`). Prior references use `shift(1)`.
- `--as-of` clips the output to buckets whose theoretical close is at or before that UTC time. The default is the current time. It is a candle-close filter, not a point-in-time database query.
- Nothing is backward-filled or forward-filled. A missing bucket stays NaN, so the return after it is undefined instead of spanning two buckets.
- Cross-asset alignment uses the exact UTC bucket. Both candles have the same theoretical close, so neither side is taken from a later bucket.
- No normalization statistic is fitted on the dataset. Every z-score uses a trailing window. Scalers for a model belong to the training fold of a later milestone.
- `tests/test_features.py` changes, removes, and flags future candle rows after a cutoff and compares earlier output rows. It also checks a close-time-filtered build. This guards the rolling calculations against centered windows and backward fills, not against later database or quality-note updates.

### Data quality and eligibility

The grid has one row per bucket in the requested range. A bucket without a usable candle is still a row, with empty prices, so the gap is visible. No candle is invented for it.

Each row gets one `eligibility` value. When several apply, the first in this list wins:

| Eligibility | Meaning |
| --- | --- |
| `missing_candle` | No stored candle. `quality_note` shows `empty` or `unresolved` when a note exists |
| `invalid_candle` | A row exists but has non-finite or non-positive prices, negative volume, inconsistent OHLC, or disagreeing duplicates |
| `quality_flagged` | Valid candle with an OHLCV or unclassified conflict note, an open quality note, or `estimated`/`synthetic` provenance |
| `warmup` | The lookback reaches before the first loaded candle. More history fixes it |
| `incomplete_window` | The lookback is inside loaded history but contains a missing, invalid, or flagged bucket |
| `invalid_value` | The window is complete but a feature is undefined: zero MAD, zero prior median volume, constant window |
| `missing_counterpart` | Own features are complete but the other market lacks a complete aligned window |
| `eligible` | Candle usable and every feature finite |

Only `eligible` rows may feed a model. Warm-up and data quality are separate on purpose: `warmup` means the history request started too late, `incomplete_window` means a real gap or a disputed candle is inside the window. A rolling window requires every bucket in it to be usable, so one missing bucket makes the next 73 rows `incomplete_window`. That is deliberate: a volatility estimate over a bridged gap would understate the move across the gap.

Unusable candles are not feature inputs. A provenance-only conflict has identical OHLCV and stays usable. Trade-id notes have no bucket and are reported in the metadata, not mapped to rows. Prices become float64 at the loader boundary. Identical duplicate rows collapse to one. Divisions with a zero or non-finite denominator give NaN, and any remaining infinity is replaced with NaN and counted.

### The dataset artifact

`data/features/` (gitignored) receives:

- `features_v1_300s_BTC-USD_ETH-USD_<start>_<end>_<artifact-id>.csv`: one row per product and bucket, sorted by product then time. Context columns (`product_id`, `bucket_start`, `available_at`, `granularity_seconds`, `provenance`, `quality_note`, `open`, `high`, `low`, `close`), the 15 feature columns, then `eligibility` and `eligible`. Empty cells are undefined values.
- `<same name>.metadata.json`: feature set version, request and as-of time, loaded interval, sync checkpoints, open trade-id gap counts, the configuration, the feature dictionary with formulas, units, and lookbacks, the column schema, the eligibility policy, per-product quality counts, a fingerprint of the source rows, and `content_sha256` of the CSV.

`artifact_id` hashes the source fingerprint, feature configuration, request, and CSV content hash. Generation timestamps are excluded, so identical inputs remain idempotent while changed source data or configuration cannot silently replace an earlier artifact. `generated_at` remains metadata only.

### Reproduce a real dataset

```powershell
docker compose up -d --wait
uv run alembic upgrade head
uv run marketwatch-sync --product BTC-USD --product ETH-USD --granularity 300 --since 2026-12-07T16:00:00Z
uv run marketwatch-features --start 2026-12-07T16:00:00Z --end 2026-12-14T16:05:00Z --as-of 2026-12-14T16:05:00Z
```

The sync downloads seven days of 300-second candles in 7 requests per product, inside the default 8-request budget. On a database that already has a checkpoint, `--since` is ignored and the sync only catches up. Use `--json` on `marketwatch-features` for a machine-readable summary.

## Linting and tests

```powershell
uv run ruff check .
uv run ruff format --check .
uv run pytest
```

`pytest` uses `httpx.MockTransport` for REST and in-process fake sockets for the live feed. It does not call Coinbase. A live check is a separate manual command, as in the examples above.

## Scope limitations

- The product watches public BTC-USD and ETH-USD data. It is not a general market terminal.
- Live trades exist only while the collector is connected. `marketwatch-quality` can fold a recent missing print into a still-open bucket, or replace a closed incomplete bucket with a REST candle. Prints older than the REST page cap stay unresolved. `marketwatch-live` and `marketwatch-aggregate` do not do that repair.
- A live candle is `final` only for a bucket one subscribed session watched from its start through its end. That is an observation window, not a lossless exchange capture. A confirmed trade-id hole makes the bucket incomplete even when the socket stayed up. A partial candle is not stored as complete history. A late trade is dropped from every requested granularity, and the local clock can close a bucket before a delayed print arrives.
- REST history is labeled `backfill`. Live aggregates are labeled `live`. A candle rebuilt from recovered prints is labeled `recovered`. The in-memory deduplicator keeps 4096 trades. There is no raw-trade table.
- Incremental sync runs in one process. The advisory lock stops a second process from starting, and it is released when that process exits. A crashed run can leave a `running` job that the next process does not mark failed. The scheduler is not distributed, and it does not start on import.
- Anomaly scores will not be evidence of fraud or of a future crash.
- Feature datasets are built offline from stored candles and exported as files. They are not computed live, not stored in PostgreSQL, and are not anomaly scores.
- There is no trading execution, brokerage login, agent, or retrieval workflow in this project.
- Nothing in this repository deploys to AWS or spends cloud budget.
