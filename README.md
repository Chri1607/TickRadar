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
| Market data | Not installed | `httpx`, `websockets`, Pydantic |
| Series and models | Not installed | pandas, NumPy, SciPy, scikit-learn, MLflow |
| API and database | Not installed | FastAPI, Uvicorn, psycopg, Alembic, PostgreSQL 17 |
| Dashboard | Not installed | Streamlit, Plotly |
| Delivery | Not installed | Docker Compose, GitHub Actions, EC2 and EBS |

Python 3.12 is pinned in `.python-version`. The default `python` on a workstation may be newer. Use `uv` so the project does not follow that default. Python 3.14 is outside `requires-python` because the blueprint standardizes on 3.12 or 3.13 for the scientific stack.

## Architecture summary

The codebase is a modular monolith. One package, `marketwatch`, owns the future pipeline. Subpackages reserve the boundaries without implementing them:

```text
src/marketwatch/
  ingestion/      WebSocket, REST, reconnect
  aggregation/    1-minute and 5-minute candles
  database/       schema and persistence
  features/       causal feature transforms
  models/         baseline, Isolation Forest, GMM
  evaluation/     temporal splits and scorecards
  api/            FastAPI
  dashboard/      Streamlit and Plotly
  services/       backfill, replay, and scoring jobs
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

That diagram is the target. None of those runtime pieces exist yet. The full version, including the quality rules and the AWS constraints, is in [docs/architecture.md](docs/architecture.md).

## Current implementation status

Milestone 01 — project foundation — is the work in this repository today.

Implemented:

- The `marketwatch` package layout.
- Reproducible project metadata, a lockfile, pytest, and Ruff.
- The product specification and the architecture description.

Not implemented, and not claimed as working:

- Live streaming and REST ingestion.
- PostgreSQL, migrations, and data-quality jobs.
- Feature engineering, statistical models, Isolation Forest, Gaussian mixtures, and MLflow.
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

Commands below are for Windows PowerShell. They do not require an API key. Milestone 01 does not read `.env`.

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

`uv sync` creates `.venv`, installs the locked development tools, and installs this project in editable mode. The import prints `0.0.1`.

Optional copy of the environment template, still unused by Milestone 01:

```powershell
Copy-Item .env.example .env
```

Do not commit `.env`.

## Linting and tests

```powershell
uv run ruff check .
uv run pytest
```

`ruff check` lints `src` and `tests`. `pytest` checks that the installed distribution version matches `pyproject.toml` and that each planned subpackage imports as a package.

## Scope limitations

- The product watches public BTC-USD and ETH-USD data. It is not a general market terminal.
- Live data will exist only while a collector is running. That collector is not part of this milestone.
- REST history, when it is built, must be labeled as backfill.
- Anomaly scores will not be evidence of fraud or of a future crash.
- There is no trading execution, brokerage login, agent, or retrieval workflow in this project.
- Milestone 01 does not deploy anything and does not spend cloud budget.
