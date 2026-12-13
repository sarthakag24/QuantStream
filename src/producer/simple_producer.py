from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092"})
delivered = 0

def on_delivery(error, message):
    global delivered
    if error:
        print(f"Failed: {error}")
    else:
        delivered += 1

for i in range(1, 101):
    text = f"message {i}"
    producer.produce("test", value=text.encode("utf-8"), on_delivery=on_delivery)
    producer.poll(0)

producer.flush(10)
print(f"Delivered {delivered} of 100 messages")