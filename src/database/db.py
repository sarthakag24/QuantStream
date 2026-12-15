import os
import time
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



class ResilientConnection:
    """Keeps a database connection and retries when the database is down."""

    def __init__(self, max_retries=5):
        self.max_retries = max_retries
        self.connection = None

    def call(self, save_function, *args):
        """Run save_function(connection, *args), retrying if the database is down."""
        for attempt in range(1, self.max_retries + 1):
            try:
                if self.connection is None:
                    self.connection = connect()
                return save_function(self.connection, *args)
            except (psycopg.OperationalError, psycopg.InterfaceError) as error:
                wait = 2 ** attempt  # 2, 4, 8, 16, 32 seconds
                print(f"Database unavailable ({type(error).__name__}). "
                      f"Retry {attempt}/{self.max_retries} in {wait}s")
                self.close()
                time.sleep(wait)
        raise RuntimeError("Database still unavailable. Stopping so Kafka "
                           "redelivers after restart.")

    def close(self):
        try:
            if self.connection is not None:
                self.connection.close()
        except psycopg.Error:
            pass
        self.connection = None