import sys
from pathlib import Path
from confluent_kafka import KafkaException
from fastapi import FastAPI, HTTPException
from psycopg.rows import dict_row

SRC = Path(__file__).resolve().parents[1]
sys.path.append(str(SRC / "database"))
sys.path.append(str(SRC / "risk"))
from db import connect
from portfolio import HOLDINGS
from kafka_lag import consumer_lag, dead_letter_count

app = FastAPI(title="QuantStream API")


def fetch(sql, params=()):
    """Run a SELECT query and return the rows as dictionaries."""
    with connect() as conn:
        with conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(sql, params)
            return cursor.fetchall()


def clamp(limit):
    return min(max(limit, 1), 500)


@app.get("/")
def home():
    return {"status": "QuantStream API is running"}


@app.get("/stocks")
def latest_prices():
    """Latest price of every stock."""
    return fetch(
        """
        SELECT DISTINCT ON (symbol) symbol, price, volume, event_time
        FROM market_events
        ORDER BY symbol, event_time DESC
        """
    )


@app.get("/stocks/{symbol}/history")
def price_history(symbol: str, limit: int = 50):
    """Recent prices of one stock, newest first."""
    rows = fetch(
        "SELECT price, volume, event_time FROM market_events "
        "WHERE symbol = %s ORDER BY event_time DESC LIMIT %s",
        (symbol.upper(), clamp(limit)),
    )
    if not rows:
        raise HTTPException(status_code=404, detail=f"No data for {symbol}")
    return rows


@app.get("/analytics/{symbol}")
def analytics(symbol: str, limit: int = 20):
    """Recent returns, moving average and volatility of one stock."""
    rows = fetch(
        "SELECT simple_return, log_return, moving_average, volatility, event_time "
        "FROM stock_analytics WHERE symbol = %s ORDER BY event_time DESC LIMIT %s",
        (symbol.upper(), clamp(limit)),
    )
    if not rows:
        raise HTTPException(status_code=404, detail=f"No analytics for {symbol}")
    return rows


@app.get("/portfolio")
def portfolio():
    """Holdings plus the latest portfolio value and P&L."""
    holdings = [
        {"symbol": s, "quantity": qty, "buy_price": buy}
        for s, (qty, buy) in HOLDINGS.items()
    ]
    latest = fetch(
        "SELECT portfolio_value, pnl, created_at FROM risk_metrics "
        "ORDER BY id DESC LIMIT 1"
    )
    return {"holdings": holdings, "latest": latest[0] if latest else None}


@app.get("/risk/latest")
def risk_latest():
    """Newest risk numbers: drawdown, VaR and volatility."""
    rows = fetch("SELECT * FROM risk_metrics ORDER BY id DESC LIMIT 1")
    if not rows:
        raise HTTPException(status_code=404, detail="No risk data yet")
    return rows[0]


@app.get("/risk/history")
def risk_history(limit: int = 100):
    """Recent risk numbers, newest first."""
    return fetch(
        "SELECT * FROM risk_metrics ORDER BY id DESC LIMIT %s", (clamp(limit),)
    )


@app.get("/alerts")
def recent_alerts(limit: int = 10):
    """Most recent alerts, newest first."""
    return fetch(
        "SELECT symbol, price, reasons, event_time FROM alerts "
        "ORDER BY event_time DESC LIMIT %s",
        (clamp(limit),),
    )


@app.get("/metrics")
def system_metrics():
    """Simple health numbers: row counts and how fresh the data is."""
    return fetch(
        """
        SELECT
            (SELECT COUNT(*) FROM market_events)   AS events,
            (SELECT COUNT(*) FROM stock_analytics) AS analytics_rows,
            (SELECT COUNT(*) FROM alerts)          AS alerts,
            (SELECT COUNT(*) FROM risk_metrics)    AS risk_rows,
            (SELECT MAX(event_time) FROM market_events) AS latest_event_time,
            EXTRACT(EPOCH FROM now() - (SELECT MAX(event_time) FROM market_events))
                AS seconds_since_last_event
        """
    )[0]



@app.get("/lag")
def lag():
    """How far behind each consumer group is, plus dead-letter count."""
    try:
        return {"groups": consumer_lag(), "dead_letters": dead_letter_count()}
    except KafkaException as error:
        raise HTTPException(status_code=503, detail=f"Kafka unreachable: {error}")