from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
})

def on_delivery(error, message):
    if error:
        print(f"Failed: {error}")
    else:
        key = message.key().decode("utf-8")
        value = message.value().decode("utf-8")
        print(f"{key} {value} -> partition {message.partition()}, offset {message.offset()}")

prices = [
    ("INFY", 1500), ("TCS", 4100), ("WIPRO", 300), ("HDFC", 1700),
    ("INFY", 1505), ("TCS", 4090), ("WIPRO", 302), ("HDFC", 1710),
]

for symbol, price in prices:
    producer.produce(
        "stock_prices",
        key=symbol.encode("utf-8"),
        value=str(price).encode("utf-8"),
        on_delivery=on_delivery,
    )

producer.flush(10)