import sys
from pathlib import Path

from fastapi import FastAPI
from psycopg.rows import dict_row

sys.path.append(str(Path(__file__).resolve().parents[1] / "database"))
from db import connect

app = FastAPI(title="QuantStream API")


def fetch(sql, params=()):
    """Run a SELECT query and return the rows as dictionaries."""
    with connect() as conn:
        with conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(sql, params)
            return cursor.fetchall()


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


@app.get("/alerts")
def recent_alerts(limit: int = 10):
    """Most recent alerts, newest first."""
    return fetch(
        "SELECT symbol, price, reasons, event_time FROM alerts "
        "ORDER BY event_time DESC LIMIT %s",
        (min(max(limit, 1), 100),),
    )