import json
import time

import psycopg
from confluent_kafka import Consumer, Producer

from db import connect, save_alert, save_event

SERVERS = {"bootstrap.servers": "localhost:9092", "broker.address.family": "v4"}
DEAD_LETTER_TOPIC = "market_dead_letters"
MAX_RETRIES = 5

# Errors caused by the MESSAGE itself. Retrying will never fix these.
BAD_DATA = (ValueError, KeyError, TypeError,
            psycopg.DataError, psycopg.IntegrityError)
# Errors caused by the DATABASE being unreachable. Retrying can fix these.
DATABASE_DOWN = (psycopg.OperationalError, psycopg.InterfaceError)

consumer = Consumer({
    **SERVERS,
    "group.id": "storage-team",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,  # we move the bookmark ourselves
})
producer = Producer(SERVERS)
connection = None
consumer.subscribe(["market_events", "market_alerts"])


def save_with_retry(topic, data):
    """Save to PostgreSQL. If the database is down, wait and try again."""
    global connection
    save = save_event if topic == "market_events" else save_alert
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            if connection is None:
                connection = connect()
            save(connection, data)
            return
        except DATABASE_DOWN as error:
            wait = 2 ** attempt  # 2, 4, 8, 16, 32 seconds
            print(f"Database unavailable ({type(error).__name__}). "
                  f"Retry {attempt}/{MAX_RETRIES} in {wait}s")
            try:
                if connection is not None:
                    connection.close()
            except psycopg.Error:
                pass
            connection = None
            time.sleep(wait)
    raise RuntimeError("Database still unavailable. Stopping so Kafka "
                       "redelivers this message after restart.")


def send_to_dead_letter(message, reason):
    """Keep a bad message (and why it failed) instead of losing it."""
    record = {
        "reason": str(reason)[:500],
        "source_topic": message.topic(),
        "partition": message.partition(),
        "offset": message.offset(),
        "payload": message.value().decode("utf-8", errors="replace"),
    }
    producer.produce(DEAD_LETTER_TOPIC, key=message.key(),
                     value=json.dumps(record).encode("utf-8"))
    if producer.flush(10) > 0:  # must be stored BEFORE we commit the offset
        raise RuntimeError("Could not write to the dead-letter topic")


saved = 0
dead = 0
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
            save_with_retry(message.topic(), data)
            saved += 1
            if saved % 50 == 0:
                print(f"Processed {saved} messages")
        except BAD_DATA as error:
            send_to_dead_letter(message, error)
            dead += 1
            print(f"Dead-lettered message at offset {message.offset()}: {error}")

        consumer.commit(message=message, asynchronous=False)
except KeyboardInterrupt:
    print("Stopping")
finally:
    consumer.close()
    if connection is not None:
        connection.close()
    print(f"Saved: {saved}, dead-lettered: {dead}")