import json

from confluent_kafka import Consumer

from portfolio import value_and_pnl

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "group.id": "risk-team",
    "auto.offset.reset": "earliest",
})
consumer.subscribe(["market_events"])

latest_prices = {}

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
            latest_prices[event["symbol"]] = float(event["price"])
        except (ValueError, KeyError, TypeError) as error:
            print(f"Skipped bad event: {error}")
            continue

        result = value_and_pnl(latest_prices)
        if result is not None:
            value, pnl = result
            print(f"Portfolio value={value:,.2f}  P&L={pnl:+,.2f}")
except KeyboardInterrupt:
    print("Stopping")
finally:
    consumer.close()