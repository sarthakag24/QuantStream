import json

from confluent_kafka import Consumer

REQUIRED_FIELDS = ["event_id", "event_type", "symbol", "price", "volume", "timestamp"]


def is_valid(event):
    if not isinstance(event, dict):
        return False
    if any(field not in event for field in REQUIRED_FIELDS):
        return False
    return (
        isinstance(event["price"], (int, float))
        and event["price"] > 0
        and isinstance(event["volume"], int)
        and event["volume"] > 0
    )


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "group.id": "market-readers",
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
            event = json.loads(message.value().decode("utf-8"))
        except ValueError:
            print("Skipped: not valid JSON")
            continue
        if not is_valid(event):
            print(f"Skipped invalid event: {event}")
            continue
        print(f"{event['symbol']}  price={event['price']}  volume={event['volume']}")
except KeyboardInterrupt:
    print("Stopping")
finally:
    consumer.close()