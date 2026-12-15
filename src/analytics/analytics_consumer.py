import json
import sys
from pathlib import Path

from confluent_kafka import Consumer

from indicators import update

sys.path.append(str(Path(__file__).resolve().parents[1] / "database"))
from db import ResilientConnection, save_analytics

database = ResilientConnection()

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "group.id": "analytics-team",
    "auto.offset.reset": "earliest",
    "enable.auto.offset.store": False,  # we mark messages as done ourselves
})
consumer.subscribe(["market_events"])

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
            volume = int(event["volume"])
            if price <= 0 or volume <= 0:
                raise ValueError("price and volume must be positive")
        except (ValueError, KeyError, TypeError) as error:
            print(f"Skipped bad event: {error}")
            continue

        result = update(symbol, price, volume)
        database.call(save_analytics, event, result)

        line = f"{symbol:6} price={price:.2f}"
        if "return" in result:
            line += f"  ret={result['return']:+.3%}"
        if "ma" in result:
            line += f"  MA={result['ma']:.2f}"
        if "volatility" in result:
            line += f"  vol={result['volatility']:.3%}"
        if result.get("spike"):
            line += f"  SPIKE x{result['volume_ratio']:.1f}"
        print(line)
        consumer.store_offsets(message=message)  # done: safe to commit
except KeyboardInterrupt:
    print("Stopping")
finally:
    consumer.close()
    database.close()