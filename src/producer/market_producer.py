import json
import random
import time

from confluent_kafka import Producer

from market_simulator import make_event, prices

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
})


def on_delivery(error, message):
    if error:
        print(f"Failed: {error}")
    else:
        key = message.key().decode("utf-8")
        print(f"{key} -> partition {message.partition()}, offset {message.offset()}")


for _ in range(100):
    symbol = random.choice(list(prices))
    event = make_event(symbol)
    producer.produce(
        "market_events",
        key=symbol.encode("utf-8"),
        value=json.dumps(event).encode("utf-8"),
        on_delivery=on_delivery,
    )
    producer.poll(0)
    time.sleep(0.5)

producer.flush(10)