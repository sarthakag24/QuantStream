import json

from confluent_kafka import Consumer

from indicators import update

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "group.id": "analytics-team",
    "auto.offset.reset": "earliest",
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
            if price <= 0:
                raise ValueError("price must be positive")
        except (ValueError, KeyError, TypeError) as error:
            print(f"Skipped bad event: {error}")
            continue

        simple_return, moving_average, volatility = update(symbol, price)

        line = f"{symbol:6} price={price:.2f}"
        if simple_return is not None:
            line += f"  return={simple_return:+.3%}"
        if moving_average is not None:
            line += f"  MA={moving_average:.2f}"
        if volatility is not None:
            line += f"  vol={volatility:.3%}"
        print(line)
except KeyboardInterrupt:
    print("Stopping")
finally:
    consumer.close()