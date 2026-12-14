from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "group.id": "python-team",
    "auto.offset.reset": "earliest",
})

consumer.subscribe(["stock_prices"])

try:
    while True:
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            print(f"Error: {message.error()}")
            continue
        print(f"partition {message.partition()}: {message.value().decode('utf-8')}")
except KeyboardInterrupt:
    print("Stopping")
finally:
    consumer.close()