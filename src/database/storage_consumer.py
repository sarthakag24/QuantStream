import json

import psycopg
from confluent_kafka import Consumer

from db import connect, save_alert, save_event

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",
    "group.id": "storage-team",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,  # we move the bookmark ourselves
})
connection = connect()
consumer.subscribe(["market_events", "market_alerts"])
saved = 0

try:
    while True:
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            print(f"Error: {message.error()}")
            continue

        try:
            data = json.loads(message.value())
            if message.topic() == "market_events":
                save_event(connection, data)
            else:
                save_alert(connection, data)
            saved += 1
            if saved % 50 == 0:
                print(f"Processed {saved} messages")
        except (ValueError, KeyError, TypeError,
                psycopg.DataError, psycopg.IntegrityError) as error:
            print(f"Skipped bad message: {error}")

        consumer.commit(message=message, asynchronous=False)
except KeyboardInterrupt:
    print("Stopping")
finally:
    consumer.close()
    connection.close()
    print(f"Total processed: {saved}")