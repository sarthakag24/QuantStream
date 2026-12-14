import json

from confluent_kafka import Consumer, Producer

from detectors import detect
from isolation import is_anomaly

SERVERS = {"bootstrap.servers": "localhost:9092", "broker.address.family": "v4"}

consumer = Consumer({**SERVERS, "group.id": "anomaly-team", "auto.offset.reset": "earliest"})
producer = Producer(SERVERS)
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

        reasons = detect(symbol, price, volume)
        if is_anomaly(symbol, price, volume):
            reasons.append("isolation forest")
        if not reasons:
            continue

        alert = {
            "event_id": event.get("event_id"),
            "symbol": symbol,
            "price": price,
            "reasons": reasons,
            "timestamp": event.get("timestamp"),
        }
        producer.produce("market_alerts", key=symbol.encode("utf-8"),
                         value=json.dumps(alert).encode("utf-8"))
        producer.poll(0)
        print(f"ALERT {symbol} price={price:.2f}: {', '.join(reasons)}")
except KeyboardInterrupt:
    print("Stopping")
finally:
    producer.flush(10)
    consumer.close()