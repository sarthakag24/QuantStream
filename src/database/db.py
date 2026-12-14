import os

import psycopg
from dotenv import load_dotenv

load_dotenv()  # reads .env from the project folder


def connect():
    return psycopg.connect(
        host="127.0.0.1",
        port=5433,
        dbname="quantstream",
        user="quant",
        password=os.environ["POSTGRES_PASSWORD"],
        autocommit=True,  # save every insert immediately
    )


def save_event(conn, event):
    conn.execute(
        """
        INSERT INTO market_events (event_id, symbol, price, volume, event_time)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
        """,
        (event["event_id"], event["symbol"], event["price"],
         event["volume"], event["timestamp"]),
    )


def save_alert(conn, alert):
    conn.execute(
        """
        INSERT INTO alerts (event_id, symbol, price, reasons, event_time)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
        """,
        (alert["event_id"], alert["symbol"], alert["price"],
         ", ".join(alert["reasons"]), alert["timestamp"]),
    )



def save_analytics(conn, event, result):
    conn.execute(
        """
        INSERT INTO stock_analytics (event_id, symbol, simple_return,
            log_return, moving_average, volatility, event_time)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
        """,
        (event["event_id"], event["symbol"], result.get("return"),
         result.get("log_return"), result.get("ma"),
         result.get("volatility"), event["timestamp"]),
    )


def save_risk(conn, value, pnl, max_drawdown, var_95, volatility):
    conn.execute(
        """
        INSERT INTO risk_metrics (portfolio_value, pnl, max_drawdown,
            var_95, volatility)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (value, pnl, max_drawdown, var_95, volatility),
    )