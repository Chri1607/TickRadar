# Architecture

Status: target design for the platform. Milestones 02 and 03 implement historical Coinbase REST candles, JSON snapshots, and PostgreSQL. Milestone 04 adds the live trade WebSocket. Milestone 05 aggregates those trades into 1-minute and 5-minute candles in memory. Milestone 06 deduplicates trades, records gaps, and repairs a bounded hole from REST. Milestone 07 keeps closed history current with incremental sync, checkpoints, a single-process scheduler, and a status command. Milestone 08 builds causal features from stored candles and exports them as a versioned dataset. Models, the API, and the dashboard are still planned.

## Implemented now and later

The package layout comes from Milestone 01. Milestone 02 fills the historical REST path inside `marketwatch.ingestion`. Packaging, import, Ruff, and pytest still gate every change.

| Component | Package | Implemented now | Later responsibility |
| --- | --- | --- | --- |
| Ingestion | `marketwatch.ingestion` | Historical REST candles, recent REST trades, and a live matches/heartbeat WebSocket | Additional feeds |
| Aggregation | `marketwatch.aggregation` | 60-second and 300-second candles from validated trades, in memory | Feature inputs |
| Quality | `marketwatch.quality` | Dedup, gap notes, one bounded REST repair, reconciliation, optional persist | Further recovery policies |
| Database | `marketwatch.database` | Markets, candles, ingestion jobs, quality notes, checkpoints, Alembic | Features, scores, regimes |
| Features | `marketwatch.features` | Causal price, volatility, volume, and BTC/ETH features from stored candles; eligibility; CSV and metadata export | Persisted feature rows, if a later milestone needs them |
| Models | `marketwatch.models` | Package boundary only | Baseline rules, Isolation Forest, GMM |
| Evaluation | `marketwatch.evaluation` | Package boundary only | Temporal splits, scorecards, MLflow records |
| API | `marketwatch.api` | Package boundary only | FastAPI read models and health |
| Dashboard | `marketwatch.dashboard` | Package boundary only | Streamlit pages and Plotly charts |
| Jobs | `marketwatch.services` | Incremental sync, scheduler, persistent status | Replay and scoring processes |
| Product contract | `docs/product-spec.md` | Written | Remains the scope reference |
| This document | `docs/architecture.md` | Written | Updated when a boundary becomes real |
| Toolchain | `pyproject.toml`, `uv.lock` | pytest, Ruff, `httpx`, pandas, NumPy | Further libraries added when code imports them |

Model code, the HTTP API, and the dashboard are not implemented. PostgreSQL stores historical candles, reconciled quality candles, and quality notes. `marketwatch-live` and `marketwatch-aggregate` still keep their candles in memory. `marketwatch-quality --persist` is the command that writes a reconciled candle. There is no raw-trade table.

## Implemented historical REST path

The downloader fetches exchange candles and does not aggregate trades. PostgreSQL is a separate step, used only when `--persist` is `database` or `both`.

```text
CLI or fetch_historical_candles
  -> CoinbaseRestClient GET /products/{product_id}/candles
  -> parse [timestamp, low, high, open, close, volume]
  -> keep rows inside [start, end), drop the rest
  -> deduplicate by product, granularity, and bucket start
  -> list missing bucket starts without filling them
  -> data/raw/coinbase/*.json with provenance backfill
```

`CoinbaseRestClient` is an `httpx.Client` with a 5-second connect timeout and a 15-second read timeout. `start` and `end` are sent together as Unix seconds. Pages cover at most 299 buckets because the exchange rejects a selection above 300 candles and may include one candle before `start`. The default request cap is 8 and the hard cap is 24. Transient failures retry at most 3 times. Invalid payloads do not retry.

One-minute and five-minute series are selected with `granularity=60` and `granularity=300`. They are the exchange's own buckets. The REST downloader does not call `marketwatch.aggregation`.

## Implemented live trade path

`marketwatch-live` is a separate process from the REST downloader. It uses asyncio because the work is waiting for the next WebSocket frame. The `websockets` library owns the socket. Parsing lives in `trades.py` and does not know how the frame arrived.

```text
marketwatch-live
  -> CoinbaseTradeFeed connects to wss://ws-feed.exchange.coinbase.com
  -> subscribe matches + heartbeat for BTC-USD and/or ETH-USD
  -> parse_feed_message
       match / last_match for a requested product -> Trade
       confirmed subscriptions / heartbeat / unknown type -> ignored
       incomplete subscription, malformed trade, or unrequested product -> rejected
       error -> stop, no reconnect
  -> on close, handshake failure, or 30s of silence: backoff, reconnect, subscribe again
  -> stop at --max-events, --duration, Ctrl+C, or the reconnect bound
```

A `Trade` is one print. `marketwatch-live` does not write it into `candles`. `provenance` is `live`. REST candles stay `backfill`. The feed can miss prints while it is disconnected. Repair is a separate command, described below. The live collector itself still does not call REST.

The duration deadline bounds the handshake, the subscribe send, each read, and the reconnect wait. Reaching it finishes the collection. A connect or liveness timeout that still has duration left is retried. Closing the socket afterwards can take up to 5 seconds and is not included in the duration. Both the outer trade iterator and the session iterator are closed with `contextlib.aclosing` before `collect_trades` returns, including when the caller breaks, cancels, or the session raises.

The library's own automatic reconnect iterator is not used. Reconnect policy stays in `CoinbaseTradeFeed`, so the bound, the backoff, and cancellation are visible in this repository.

`sequence` on a match is not a contiguous trade counter. Coinbase increments it for order-book messages that this subscription does not receive. `trade_id_gaps` counts gap occurrences against a per-product high-water mark. The mark never decreases, and the counter is not the number of missing ids. The collector does not fetch the missing prints.

A `subscriptions` frame confirms the session only when it names `matches` and `heartbeat` for every requested product. Confirmation is cleared at the start of each connection. A trade is still accepted if it arrives before that frame. Products this collector did not request are rejected.

## Implemented streaming aggregation

`marketwatch-aggregate` is a separate command from `marketwatch-live`. The engine in `aggregation/engine.py` does not import the socket client. `aggregation/stream.py` iterates the existing feed and passes each validated `Trade` to `TradeAggregator`.

```text
marketwatch-aggregate
  -> CoinbaseTradeFeed (connect, subscribe, reconnect, cancel)
  -> validated Trade
  -> TradeAggregator, one open bucket per product and granularity
       exchange_time selects the UTC half-open bucket
       (exchange_time, trade_id) orders open and close
       high, low, and volume update from every accepted trade
  -> Candle with provenance live
       coverage starts at subscribe and subscription confirmation
       final: that session covered the bucket start, no gap, bucket ended
       partial: late join, gap, last_match before the session, or early stop
       late trade: rejected for every granularity, or for none
       empty bucket: not emitted, including for an idle product
  -> on_candle for every observation; the return value keeps no history
  -> print the closed candle and the run summary
```

A trade is accepted for every requested granularity or for none, so a 5-minute candle matches the 1-minute candles built from accepted trades. Missing minutes stay missing. The open bucket keeps running totals, not the trade list. `note_time(now)` moves the watermark for every configured product and granularity, including series with no open bucket. The bucket that contains `now` stays eligible. `advance(now)` then emits buckets whose end has been reached. Shutdown samples the clock once, before the socket close, and calls `close(now)`. A slow close cannot move that cutoff. Between trades, a quiet bucket waits for the next trade or for shutdown. There is no second timer task. The local clock can finalize a bucket before a delayed exchange event arrives; that event is late and is not repaired by this command. `marketwatch-aggregate` does not call PostgreSQL. `final` is an uninterrupted observation window, not a promise of lossless exchange data.

`aggregate_feed` accepts two hooks used by the quality pass. `accept_trade` can refuse a duplicate before `add`. The clock still advances. `on_reconnect` runs after the feed records the gap and before the new session's coverage starts. `would_accept` tells a caller whether an open bucket can still take a print, without mutating the engine. A recovered print for a closed bucket is not pushed through the late path.

## Implemented quality and recovery path

`marketwatch.quality` imports ingestion, aggregation, and the database. The database package does not import quality. Networking stays in the REST client and `CoinbaseTradeFeed`. The aggregator does not know about REST. Recovery decisions stay in `quality`.

```text
marketwatch-quality
  -> CoinbaseTradeFeed (existing reconnect lifecycle)
  -> accept_trade
       TradeDeduper: (product_id, trade_id), capacity 4096
       identical payload -> drop
       different payload -> conflict, drop
       unseen, including out of order -> keep
  -> GapTracker
       trade_id jump > 1 -> suspected
       heartbeat last_trade_id >= gap end -> confirmed
       reconnect -> next jump confirmed immediately
       sequence jump -> ignored
  -> TradeAggregator
  -> while a confirmed hole's bucket is still open:
       GET /products/{id}/trades, newest first, CB-AFTER, max 3 pages
       fold accepted prints, provenance recovered
  -> after the observation cutoff:
       classify each elapsed bucket
       rebuild a closed bucket only with a proven leading id, contiguous ids, and a proven trailing id
       otherwise GET /products/{id}/candles for repairable buckets
       reconcile
       optional one-transaction persist
```

Classification:

| Kind | Meaning |
| --- | --- |
| `complete` | One subscribed window covered the bucket and no confirmed trade-id hole overlaps it |
| `incomplete` | A candle exists and a confirmed hole overlaps it |
| `partial` | The window did not cover the whole bucket |
| `interrupted` | The socket dropped during the bucket and no candle was kept |
| `missing` | No candle, full cover, and a confirmed hole |
| `empty` | Full cover, no candle, no confirmed hole |

Reconciliation precedence:

1. Keep a complete live candle. Record a conflict if the REST candle differs. Do not overwrite.
2. Keep a recovered candle when the remembered prints have no id hole. A REST difference is a conflict.
3. Replace a partial, interrupted, incomplete, or missing bucket with the REST candle (`backfill`) when the request returns one. Do not store the partial live candle as complete history.
4. Otherwise record the interval as unresolved. Do not invent a price or a volume.

`save_quality` writes quality notes first, then grouped `insert_candles`. The caller owns the transaction. A `CandleConflictError` rolls the new notes back with the candles. Candle identity stays `(market_id, granularity_seconds, bucket_time)`. A second identical write is a no-op. Quality-note identity is an application lookup: trade ranges by product and id span, candle notes by product, granularity, and bucket. There is no unique index, because nullable columns do not make that key reliable. One writer at a time is the intended use.

Revision `0002_quality` adds `recovered` to `ck_candles_provenance` and creates `quality_gaps`. Revision `0001_initial` is unchanged. Downgrade drops the new table and restores the previous provenance check.

Known limits of this repair:

- The public trades route returns recent prints only. A hole older than the page cap stays unresolved. A run also stops at 6 trade pages and 4 candle requests.
- A REST candle cannot be split back into trades, and it does not resolve the trade-id range.
- Recovering one id leaves the rest of the range open. The original span stays on each piece.
- The deduplicator forgets identities beyond 4096. Recovered provenance for a print that was applied does not depend on that cache.
- Gap tracking follows at most 32 active ranges, including after a split. A further range is marked unresolved immediately.
- Each product has its own reconnect arm. REST runs off the event loop. Cancelling the wait does not cancel the HTTP call.
- Heartbeats can open a trailing hole. They do not fill it, and the first heartbeat before any trade is only a baseline.
- `marketwatch-quality` does not schedule a later pass. Continuous catch-up is `marketwatch-sync`. One writer is assumed for quality notes.

## PostgreSQL persistence

`--persist json` still ends at the snapshot and never opens a connection. `--persist database` and `--persist both` continue:

```text
validated HistoricalCandles
  -> ingestion_jobs row, status running, committed
  -> one transaction:
       insert candles
       ON CONFLICT DO NOTHING for the same market, granularity, and bucket
       compare skipped rows with the stored values
       mark the job succeeded
  -> on conflict or database error:
       roll back that transaction
       mark the job failed in a new transaction
```

Identical candles are skipped. Different values for the same identity raise `CandleConflictError` and leave the stored candle unchanged. No partial candle batch remains from the failed transaction.

Tables:

| Table | Role |
| --- | --- |
| `markets` | `product_id`, base asset, quote asset |
| `candles` | UTC `bucket_time`, granularity, OHLC, volume, provenance (`backfill`, `live`, `recovered`; the check also allows `estimated` and `synthetic`), `ingested_at` |
| `ingestion_jobs` | Requested range, status, `job_type` (`backfill` or `incremental`), received, persisted, skipped, and missing counts, error text. Duration is `completed_at - started_at` |
| `quality_gaps` | A trade-id range or a candle bucket note: kind, status, optional granularity and bucket, optional id span, detail, detected time |
| `sync_checkpoints` | One row per market and granularity. `covered_until` is the exclusive end of the processed interval |

`candles` is unique on `(market_id, granularity_seconds, bucket_time)`. That unique index is also the historical range index. Prices and volume use unbounded `NUMERIC`. Timestamps are `timestamptz`. Check constraints reject non-positive prices, negative volume, inconsistent OHLC, and unknown provenance. Alembic revision `0001_initial` creates the first three tables. Revision `0002_quality` adds `quality_gaps` and allows provenance `recovered`. Revision `0003_quality_bounds` rejects a trade-id note whose end is before its start. Revision `0004_sync_checkpoints` adds `sync_checkpoints` plus `job_type` and `skipped_count` on `ingestion_jobs`. Existing job rows stay `backfill` with a skipped count of zero. The application does not call `create_all`. Downgrade of `0004` drops only those new objects.

Revision `0005_gap_evidence` adds nullable `last_attempt_at` and `conflict_kind` to `quality_gaps`. It reclassifies the old sync omission message as unresolved and recognizes the old provenance-only message. Other conflict notes remain unclassified. Downgrade drops the columns while retaining the conservative gap status.

## Incremental synchronization

`marketwatch-sync` keeps closed candles current without downloading the whole history again. `marketwatch-status` reads the result. Neither command starts when its module is imported.

```mermaid
flowchart TB
  rest["Coinbase REST candles"]
  ws["Coinbase WebSocket trades"]
  history["Historical fetch M02"]
  live["Live collector M04"]
  agg["In-memory OHLCV M05"]
  quality["Quality and recovery M06"]
  sync["Incremental sync M07"]
  schedule["Single-process scheduler"]
  db[("PostgreSQL M03")]

  rest --> history
  history --> sync
  ws --> live
  live --> agg
  live --> quality
  rest --> quality
  quality --> db
  schedule --> sync
  sync --> db
  db --> status["marketwatch-status"]
  db --> features["marketwatch-features M08"]
  features --> artifact["CSV + metadata"]
```

The diagram is the running pipeline through Milestone 08. Model jobs, FastAPI, and Streamlit are not in it.

For each product and granularity the job does this:

1. Read the checkpoint and any unresolved candle notes that are due. Choose the half-open range before any job row is written. The end is the start of the bucket that contains the current UTC time, so the unfinished candle is never stored. A range that would exceed `max_requests` is refused here and does not leave a job.
2. Commit an `ingestion_jobs` row with status `running` and `job_type` `incremental`.
3. Fetch that range with the existing REST client and `fetch_historical_candles`. A caught-up series with no overlap skips this call.
4. In one transaction, insert new candles, write quality notes, advance the checkpoint, and mark the job succeeded.
5. If that transaction or the fetch fails, roll back the candle transaction and mark the job failed in a later transaction. The checkpoint stays where it was. A value conflict is recorded separately after rollback, with the job ID and bucket. Failure records require a reachable database. A series that fails during setup can have no job row. The next series is still attempted.

An empty database does not invent a start. The command needs `--since` or `--lookback-minutes`. The default lookback is 120 minutes and the maximum is 1440. `max_requests` still caps the Coinbase pages, default 8 and never above 24.

When a checkpoint exists, `--since` is ignored. The next start is `covered_until` minus the overlap. The default overlap is 2 closed buckets. A caught-up series with overlap 0 and no due gaps records a succeeded job and does not call Coinbase. The checkpoint never moves backward.

`covered_until` is the exclusive end of the processed interval. An omitted REST bucket without a stored row is unresolved unless evidence already establishes emptiness or a conflict. Only independent coverage, such as a complete live interval with no trades, establishes an empty interval. Initial explicit starts must align to the UTC bucket. Lookback starts round down.

Overlap is safe under the existing conflict rule. Identical OHLCV and provenance are skipped. The same OHLCV with a different provenance is not sent to `insert_candles`, because that would roll the batch back. The sync writes a candle conflict note, skips the row, and still advances the checkpoint. Different OHLCV fails the job, rolls back the new rows, and does not advance the checkpoint. The stored candle stays.

Up to eight open candle notes within the lookback may extend a request if the widened range fits the page budget. Dedicated recovery waits `--gap-retry-seconds` (default 900) from `last_attempt_at`, falling back to `detected_at`. A failed job defers open notes throughout the planned range, even if a page failed early. Repeated omissions also refresh the attempt time without changing original detection. Normal overlap, forward synchronization and the contiguous range to an older gap can encounter any intervening bucket independently of its retry timer. A validated inserted or matching candle resolves an open candle note. Conflict notes survive subsequent omissions and matches. Candle repair cannot resolve trade-ID gaps.

The forward range that the checkpoint does not yet cover is retried on the next run. The space between those runs is the schedule interval, or the next manual command. It is not a tight loop. Inside one job, a transient Coinbase connection error, a retryable HTTP status, or a transient error in the candle transaction is tried again up to `--max-retries` extra times. The default is 2 and the maximum is 8. The delays are 0.5s, 1s, 2s, and so on, capped at 8s. For retryable responses including HTTP 429, the default client also passes a valid Retry-After delay capped at 30 seconds. The longer delay wins. The CLI shares this budget across fetch and persistence. A database retry uses a fresh transaction and the downloaded candles. Initial connection and job creation precede the retry loop. Value conflicts and permanent HTTP errors are not retried.

The scheduler is a loop in the calling thread. It uses a monotonic clock for the sleep and UTC for market intervals. `--max-cycles` stops it after a bound. Ctrl+C finishes the cycle already running, then stops; the sleep is sliced so shutdown does not wait out the whole interval. A failed cycle is logged and the next cycle still runs.

Overlap protection has two layers. This process cannot run two cycles at once, because the loop is one thread and a non-blocking lock skips a re-entrant call. A second process is stopped by PostgreSQL advisory lock `714071`, held until the command exits. If that lock is busy, the process exits 2. It does not mark the other process's `running` job as failed. The command detaches its lock connection from the pool before acquisition and closes it even on unlock failure. After a crash the lock dies with the connection, and the old `running` row stays for inspection. A new process may then start. There is no automatic stale-job sweeper, and the lock is not a cluster lease.

`marketwatch-status` reads jobs, checkpoints, and quality notes. Global health uses the latest incremental job for each series, including failed first runs, independently of backfills and history limits. Processed coverage requires at least one checkpoint and no open notes (unresolved, confirmed, suspected or partial), OHLCV conflicts or unclassified candle conflicts. Provenance-only conflicts are warnings. Product and granularity filters check requested checkpoint combinations only. Other summaries and listings stay global. Any missing requested checkpoint forces `data_complete` false even when processed coverage is complete. Freshness is how far `covered_until` lags now: a series is fresh when that age is at most two bucket lengths. The latest stored candle is printed separately and is not coverage. A running job is the scheduler's in-progress status. The status command does not attach to the scheduler process. It exits 0 when it can read the database, including when the data is stale or incomplete. `--json` prints the same report.

Logs use UTC timestamps and include the job id, product, and granularity. Database passwords are stripped before a message is logged or stored on the job.

## Why this is a modular monolith

The blueprint asks for a modular monolith: strict separation of responsibilities, without early microservices. The concrete form of that decision in this repository is:

- One Python project and one installable distribution, so a classmate can install a single lockfile.
- One package per responsibility, so ingestion code cannot quietly grow inside a chart page.
- Separate operating-system processes later, where the blueprint already requires them. The collector and the offline jobs will not run inside the API process. They will still be code in this same package, started by their own commands.
- A single PostgreSQL database as the system of record, rather than a database per service.

That is the right size for a two-market surveillance product built by one engineer. Network hops between "ingestion service" and "feature service" would add deployment and failure modes before there is a scaling measurement that justifies them. The process split that does matter is already required for correctness: a browser refresh must not start a collector, and a dashboard refresh must not refit a model.

Import direction is a convention in Milestone 01 because the packages do not yet call each other. The intended direction is:

```text
ingestion -> aggregation -> database
quality -> ingestion, aggregation, database
services -> ingestion, aggregation, database, quality
database -> features -> models -> evaluation
database -> api -> dashboard
services orchestrate database, features, and models
```

The dashboard does not import the database package. The API does not import the ingestion client. Models do not open sockets. When those packages gain code, this direction can be enforced with tests or an import linter. Adding that tool now would only lint empty modules.

## Target data flow

Two paths stay independent.

**Ingestion path.** Exchange feed, then validation, then a limited raw store, then candle aggregation, then features, then scoring, then alerts. This path is driven by the collector and by offline jobs.

**Serving path.** Browser, then Streamlit, then FastAPI, then queries over PostgreSQL and versioned model outputs, then charts, alerts, and downloads. This path only reads results the ingestion path has already stored.

```mermaid
flowchart TB
  subgraph sources [Sources]
    ws["Coinbase WebSocket<br/>ticker, heartbeat, matches"]
    rest["Coinbase REST<br/>candles and trades"]
  end

  subgraph collector [Collector process]
    parse["Parse and validate"]
    recover["Mark gaps and recover"]
    agg["Aggregate 1m and 5m OHLCV"]
  end

  db[("PostgreSQL")]

  subgraph learning [Offline learning jobs]
    feat["Causal features"]
    models["Baseline, Isolation Forest, GMM"]
    mlflow["MLflow"]
  end

  api["FastAPI"]
  dash["Streamlit and Plotly"]
  analyst["Analyst browser"]

  ws --> parse
  rest --> parse
  rest --> recover
  parse --> recover
  parse --> agg
  recover --> agg
  agg --> db
  db --> feat
  feat --> models
  models --> db
  models --> mlflow
  analyst --> dash
  dash --> api
  api --> db
```

The diagram above is the target system, including features, models, FastAPI, and Streamlit. Causal features run as an offline command since Milestone 08; models, FastAPI, and Streamlit are not running. The implemented path is the Milestone 08 diagram earlier in this document.

## Ingestion pipeline

Planned sequence for each product:

1. Subscribe to the public WebSocket feed, or request a bounded REST page when the task is historical.
2. Record `received_at` in UTC as soon as the message arrives.
3. Validate the payload before it influences a candle.
4. Keep a limited raw sample for audit and recovery. Do not keep every tick forever.
5. Fold accepted trades into the canonical 1-minute candle, then derive the 5-minute candle from completed 1-minute bars.
6. Persist with an idempotent key so a retry does not duplicate the interval.
7. Leave a quality flag when the interval is missing, out of order, or restored from REST.

The collector owns steps 1–7 for the live session. It has its own configuration and a clean shutdown. An HTTP request cannot start it.

## WebSocket and REST

The channels have different jobs. They are not interchangeable.

| Source | Channel or route | Responsibility | Limit to design for |
| --- | --- | --- | --- |
| WebSocket | `ticker` | Latest price context | Updates are not a fixed clock |
| WebSocket | `heartbeat` | Freshness and sequence monitoring | Detects trouble; does not fill missing trades |
| WebSocket | `matches` | Trade prints for OHLCV | Messages can be dropped |
| REST | `/products/{product_id}/candles` | Bootstrap and historical backfill | At most 300 candles per request |
| REST | trades | Targeted recovery of missing prints | Rate limits and explicit provenance |

WebSocket is the live eye. REST is the archive and the repair tool. A candle built from REST is stored as backfill. A candle built from a live match stream is stored as live. Mixing those labels would make the operations page and the replay path dishonest.

Endpoints named in the blueprint:

- `wss://ws-feed.exchange.coinbase.com`
- `https://api.exchange.coinbase.com/products/{product_id}/candles`

Subscription messages are required on the WebSocket. Milestone 04 sends that subscribe frame for `matches` and `heartbeat`. It does not call the REST trades route. Historical requests stay manual, paged, and capped so the public candle endpoint is not polled in a loop.

## Validation and OHLCV aggregation

Validation rejects or flags bad input before aggregation:

- Timestamps are timezone-aware UTC.
- Intervals are half-open, so a boundary trade belongs to exactly one candle.
- `product_id` is an explicit part of every key. BTC-USD and ETH-USD never share a candle row.
- Price and volume are finite numbers. Volume is greater than or equal to zero.
- For a candle, the low is less than or equal to the open and the close, and the high is greater than or equal to the open and the close.
- Duplicate identities upsert. They do not insert a second row.
- Gaps and out-of-order sequences produce a quality record.

Aggregation rules now implemented by `TradeAggregator` and locked by `tests/test_aggregation.py`:

- The open is the first accepted trade in `(exchange_time, trade_id)` order. The close is the last. The high and low are the extremes. Volume is the sum.
- The 60-second and 300-second series accept a trade together or reject it together. A 5-minute bar matches the 1-minute bars built from those accepted trades.
- An empty minute stays empty. It is not forward-filled. An idle product does not receive a candle for an interval the clock has already passed.
- A bucket is `final` only when one subscribed session covered it from the start through the end. Process start and socket-close time do not extend that window.

## PostgreSQL

PostgreSQL is the planned system of record because the product needs durable candles, versioned features, experiment identity, and operational history that survive a process restart. A notebook file cannot provide idempotent upserts or a shared view for the API and the jobs.

Proposed tables, not yet created:

| Table | Identity and contents |
| --- | --- |
| `market_events_raw` | Source, product, trade id or sequence, `received_at`, bounded payload |
| `candles_1m` | Product, interval start, OHLCV, origin, quality flags |
| `features_5m` | Product, timestamp, feature-set version, feature document |
| `model_runs` | Model id, dataset hash, git SHA, parameters, metrics |
| `anomaly_scores` | Product, timestamp, model id, score, threshold, alert flag |
| `regime_states` | Product, timestamp, model id, state, state metadata |
| `collector_runs` | Start, stop, disconnects, last event, lost messages, errors |

Migrations will be versioned, so a new database can be created without hand-written SQL. The driver, the migration tool, and the SQL itself are added with the database milestone. Milestone 01 has no database dependency on purpose: an unused driver would pretend that persistence exists.

Retention follows the blueprint. Durable data is the 1-minute and 5-minute aggregates and the model outputs. Raw payloads are a bounded sample.

## Feature engineering

Implemented in Milestone 08. Features are computed in `marketwatch.features` from stored candles, not inside chart code and not in the collector. The README lists every feature with its formula, units, and lookback. This section records the design.

```mermaid
flowchart LR
  db[("PostgreSQL<br/>candles, quality_gaps,<br/>sync_checkpoints")] --> loader["loader.py<br/>read-only SELECT"]
  loader --> prepare["prepare.py<br/>regular UTC grid,<br/>validation, note flags"]
  prepare --> compute["compute.py<br/>trailing windows"]
  compute --> validate["validate.py<br/>eligibility"]
  validate --> dataset["dataset.py<br/>CSV + metadata.json"]
  cli["marketwatch-features"] --> loader
  cli --> dataset
```

Responsibilities:

| Module | Role | Touches PostgreSQL |
| --- | --- | --- |
| `config.py` | Windows, feature set version, the feature dictionary, the request and its time rules | No |
| `loader.py` | Selects candles, candle notes, checkpoints, and trade-id gap counts for the request | Read-only |
| `prepare.py` | Builds one grid per product; drops misaligned, out-of-range, and not-yet-closed rows; collapses identical duplicates; marks invalid, disputed, and missing slots | No |
| `compute.py` | Pure pandas/NumPy feature math | No |
| `validate.py` | One eligibility reason per row | No |
| `dataset.py` | Orchestration, deterministic CSV, metadata | No |
| `cli.py` | `marketwatch-features` | Through the loader |

Only the loader imports the database package, so the feature math is tested on small in-memory frames. The loader selects `candles` rows directly rather than through `query_candles`, because the `Candle` type rejects the `estimated` and `synthetic` provenance values the database check still allows. Those rows must reach the pipeline so they can be flagged.

Time rules:

- A row is keyed by `bucket_start`. `available_at = bucket_start + granularity` is its theoretical candle close, not an observed receipt or recovery time.
- The loader reads from `start - (required_history - 1)` buckets so windows can warm up before the first output row. Those preload rows are not exported.
- M08 reconstructs history from the currently stored candles and quality-note states. A note may have been recorded after the observation or after `as_of`.
- `as_of` clips the request by theoretical candle closing time. It does not reconstruct the exact database state that existed then.
- Windows are trailing and need every slot usable. Prior references use `shift(1)`. No value is filled.
- BTC-USD and ETH-USD share one grid and are paired by exact bucket. There is no as-of join.
- No statistic is fitted across the dataset. Standardization for a model remains the training fold's job, as the evaluation rules require.
- Exact historical availability reconstruction is deferred to the historical replay milestone. M08 does not claim point-in-time availability or operational leakage prevention.

Quality integration with Milestones 06 and 07:

- Open candle notes (`unresolved`, `confirmed`, `suspected`, `partial`) and OHLCV or unclassified conflicts make a stored candle unusable. Provenance-only conflicts do not.
- `empty` and `unresolved` notes on a bucket without a candle are shown in `quality_note`. The bucket stays missing; no zero-volume candle is created.
- Trade-id notes have no bucket. Their open count per product is in the metadata.
- Sync checkpoints are copied into the metadata so a reader can see whether the requested range had been processed.

Eligibility separates `warmup` (the lookback starts before the first loaded candle) from `incomplete_window` (a gap or disputed candle inside loaded history), and both from `invalid_value` (a zero denominator in a complete window) and `missing_counterpart` (the other market's window is incomplete). Only `eligible` rows are model inputs.

The artifact is a CSV with JSON metadata under `data/features/`. Its identity hashes the source fingerprint, feature configuration, request, and CSV content hash; generation timestamps are excluded. Rebuilding identical inputs targets the same pair of files, while changed inputs receive distinct names. The proposed `features_5m` table below is still not created: no consumer reads features from PostgreSQL yet, and a file with a content hash and a source fingerprint is enough to reproduce a model run. A buy/sell proxy is not implemented because candles carry no aggressor side.

## Models and evaluation

Modeling lives in `marketwatch.models`. Comparison lives in `marketwatch.evaluation`. Training is a job. Serving reads the scores that job wrote.

| Task | Priority | Baseline | Candidate | Output |
| --- | --- | --- | --- | --- |
| Anomaly detection | First | Robust rolling z-score and return/volume rules | Isolation Forest | Score, training threshold, inspectable episode |
| Market regimes | Second | Volatility buckets | Gaussian mixture on training-scaled features | Descriptive state and stability |
| Volatility forecast | Stretch | Persistence or causal historical mean | Ridge or gradient boosting | Out-of-sample error, or a recorded decision to defer |

MLflow is the planned experiment log: data snapshot, feature version, seed, split, parameters, metrics, artifacts, and git SHA. No model is called better without an out-of-sample comparison. The evaluation rules, including synthetic-only precision and recall, are specified in `docs/product-spec.md`.

Milestone 01 does not add scikit-learn or MLflow. Those dependencies arrive with the first code that imports them, so the lockfile stays tied to real use.

## FastAPI

The API is the only read interface for the dashboard. Planned version-1 routes:

- `GET /health`
- `GET /ready`
- `GET /markets`
- `GET /candles`
- `GET /features`
- `GET /alerts`
- `GET /regimes`
- `GET /models/benchmark`
- `GET /ops/freshness`

Response models will carry units, UTC timestamps, provenance, and a discriminator for live, backfill, or synthetic data. `/health` can answer when the process is up. `/ready` fails when the database is not usable, so operators can tell a crashed process from an unready dependency. Those status codes are part of the later API milestone, not of this one.

The API process does not open the WebSocket and does not fit models.

## Dashboard communication

The browser talks to Streamlit. Streamlit talks to FastAPI. FastAPI reads PostgreSQL and stored model outputs.

```text
browser -> Streamlit -> FastAPI -> PostgreSQL
```

The browser never receives a database connection string. The dashboard never imports the database session that the jobs use. Pages planned in the blueprint are Market overview, Live chart, Anomaly radar, Regime monitor, Model lab, and Operations. They are listed in the product spec as the six questions version 1 must answer.

Charts render stored series. They do not synthesize missing bars to keep a line continuous.

## Docker and AWS

Local deployment, when that milestone arrives, is Docker Compose with separate containers for PostgreSQL, the API, the dashboard, and an optional collector. Each container gets a health check. Tests in CI use fixtures and a PostgreSQL service. They do not call the public exchange on every push.

The cloud shape in the blueprint is a small lab, not a production trading platform:

- One EC2 instance and an EBS volume for a limited demo dataset.
- SSH with a key, and an inbound rule restricted to the operator's IP.
- The dashboard reached through an SSH tunnel. PostgreSQL is not published on the internet.
- S3 for snapshots and ECR for images are optional.
- RDS and Fargate are possible later. They are not prerequisites.
- A `t3.micro` with about 1 GiB of RAM is too small to run a continuous live feed, PostgreSQL, the dashboard, and MLflow together. The cloud demo uses replay or a snapshot and keeps training off.
- Secrets stay in the environment or in the instance's secret store, never in git.
- A Docker volume on that instance is not an off-machine backup. Backup and restore are a later hardening milestone.
- The blueprint's lab budget alarm is an additional 20 USD ceiling. Milestone 01 creates no AWS resources and incurs no cloud cost.

## What is deliberately absent

M07 runs the scheduler in the foreground. M08 exports features as files and does not schedule them. Distributed scheduling, persisted feature rows, model training, the API, and the dashboard remain future work.
