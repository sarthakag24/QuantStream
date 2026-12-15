import json
import sys
from pathlib import Path
from collections import deque
from statistics import stdev

from confluent_kafka import Consumer

from portfolio import HOLDINGS, value_and_pnl
from var import historical_var
from drawdown import update_drawdown
from correlation import add_price, current_correlation

sys.path.append(str(Path(__file__).resolve().parents[1] / "database"))
from db import ResilientConnection, save_risk

database = ResilientConnection()

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "group.id": "risk-team",
    "auto.offset.reset": "earliest",
    "enable.auto.offset.store": False,  # we mark messages as done ourselves
})
consumer.subscribe(["market_events"])

latest_prices = {}
returns = deque(maxlen=100)  # recent portfolio returns
previous_value = None
peak, max_drawdown = 0, 0

try:
    while True:
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            print(f"Error: {message.error()}")
            continue

        try:
            event = json.loads(message.value())
            symbol = event["symbol"]
            price = float(event["price"])
            latest_prices[symbol] = price
        except (ValueError, KeyError, TypeError) as error:
            print(f"Skipped bad event: {error}")
            continue

        add_price(symbol, price)

        result = value_and_pnl(latest_prices)
        if result is None or symbol not in HOLDINGS:
            consumer.store_offsets(message=message)  # nothing to save, but handled
            continue

        value, pnl = result
        if previous_value is not None:
            returns.append((value - previous_value) / previous_value)
        previous_value = value

        line = f"value={value:,.2f}  P&L={pnl:+,.2f}"
        peak, max_drawdown = update_drawdown(value, peak, max_drawdown)
        line += f"  maxDD={max_drawdown:.3%}"

        var = historical_var(returns, value)
        if var is not None:
            line += f"  95% one-step VaR={var:,.2f}"
        if len(returns) >= 20:
            line += f"  vol={stdev(returns):.3%}"
        rho = current_correlation()
        if rho is not None:
            line += f"  corr={rho:+.2f}"
        volatility = stdev(returns) if len(returns) >= 20 else None
        database.call(save_risk, value, pnl, max_drawdown, var, volatility)
        print(line)
        consumer.store_offsets(message=message)  # done: safe to commit
except KeyboardInterrupt:
    print("Stopping")
finally:
    consumer.close()
    database.close()