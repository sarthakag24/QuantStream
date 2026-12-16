# QuantStream

Real-time stock market analytics and portfolio risk monitoring built on Apache Kafka.

> **All market data is simulated** (random-walk prices). Nothing here is real market data or financial advice.

## What it does

A simulator publishes trade events to Kafka. Four independent consumers process each event: one computes indicators, one tracks portfolio risk, one detects anomalies, and one stores everything in PostgreSQL. A FastAPI service exposes the results and a Streamlit dashboard shows them live.

## Architecture

```mermaid
flowchart LR
    SIM[Market simulator<br/>producer] -->|keyed by symbol| ME[(market_events<br/>3 partitions)]
    ME --> AN[analytics consumer]
    ME --> RK[risk consumer]
    ME --> AD[anomaly consumer]
    ME --> ST[storage consumer]
    AD --> MA[(market_alerts)]
    MA --> ST
    ST -. bad messages .-> DL[(market_dead_letters)]
    AN --> PG[(PostgreSQL)]
    RK --> PG
    ST --> PG
    PG --> API[FastAPI]
    ME -. lag .-> API
    API --> DASH[Streamlit dashboard]
```

- Messages are keyed by stock symbol, so each stock stays in order within its partition.
- Each consumer has its own consumer group, so each one sees every event.

## Features

- **Analytics:** simple and log returns, moving average, rolling volatility, volume spikes.
- **Portfolio risk:** value and unrealized P&L, historical VaR (95%), maximum drawdown, INFY/TCS correlation.
- **Anomaly detection:** z-score, price deviation, volume ratio, and an Isolation Forest model.
- **Reliability:** manual offset handling (at-least-once), idempotent inserts (`ON CONFLICT DO NOTHING`), retry with exponential backoff when the database is down, and a dead-letter topic for bad messages.
- **Monitoring:** consumer lag and dead-letter count in the API and dashboard.

## Screenshots

![Market Overview](docs/market-overview.png)
![Portfolio Risk](docs/portfolio-risk.png)
![System Monitoring](docs/system-monitoring.png)

## Run it

Requirements: Python 3.14, Docker Desktop.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Create a `.env` file in the project root (never commit it):

```
POSTGRES_PASSWORD=choose-a-password
```

Start the containers and create the database tables once:

```powershell
docker compose up -d
Get-Content src\database\schema.sql | docker exec -i postgres psql -U quant -d quantstream
```

Then start everything:

```powershell
python run_all.py
```

- Dashboard: http://localhost:8501
- API docs: http://127.0.0.1:8000/docs
- Logs: `logs/` folder. Press Ctrl+C to stop everything.

## Tests

```powershell
python -m pytest tests -q
```

16 unit tests cover returns, moving average, volatility, volume spikes, portfolio P&L, VaR, drawdown and correlation.

## Performance

Measured with `src/benchmark/benchmark.py` on a Windows laptop with Kafka and PostgreSQL in Docker, everything on one machine. Latency is the time from creating an event to seeing it in PostgreSQL, checked every 50 ms (accuracy about ±50 ms).

| Load | Delivered | Avg latency | p95 latency | Peak storage lag |
|---|---|---|---|---|
| 20 events/s (300 events) | 300/300 | 51 ms | 77 ms | 1 |
| 60 events/s (300 events) | 300/300 | 50 ms | 75 ms | 2 |
| Flood, as fast as possible (200 events, 5 runs) | 200/200 | 0.9 to 1.1 s* | 1.6 to 1.9 s* | 158 to 168 |

\* One earlier flood run was slower (about 25 events/s end to end, avg latency 7 s); it was the first run after a cold start and is not included in the range.

Findings:
- Kafka is not the bottleneck: the producer reached 3,000 to 10,000 events/s with no failures.
- The pipeline sustains about **100 to 117 events/s** end to end. Above that, events queue and latency grows.
- Likely cause (not profiled): the storage consumer commits one database insert per message. Batching inserts would raise the limit.
- No events were lost in any run.

## Limitations

- Data is simulated; prices are a random walk, not market behavior.
- **VaR is an estimate, not a guarantee.** It is computed from a short window of recent one-step returns and says nothing about losses beyond it.
- Consumer state (price history, VaR returns) is kept in memory and is lost when a consumer restarts.
- `risk_metrics` has no unique key, so a redelivered message can create a duplicate row.
- Single Kafka broker, replication factor 1: not fault tolerant.
- The benchmark was run on one machine, so numbers will differ elsewhere.