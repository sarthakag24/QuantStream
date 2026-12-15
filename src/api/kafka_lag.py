from confluent_kafka import Consumer, TopicPartition

SERVERS = {"bootstrap.servers": "localhost:9092", "broker.address.family": "v4"}
TIMEOUT = 5  # seconds to wait for Kafka before giving up

# consumer group -> topics it reads
GROUPS = {
    "analytics-team": ["market_events"],
    "risk-team": ["market_events"],
    "anomaly-team": ["market_events"],
    "storage-team": ["market_events", "market_alerts"],
}
DEAD_LETTER_TOPIC = "market_dead_letters"


def consumer_lag():
    """Return one row per group, topic and partition: committed, end, lag."""
    rows = []
    for group, topics in GROUPS.items():
        # A consumer that never subscribes does not join the group or steal
        # partitions. We only use it to read the group's saved bookmarks.
        consumer = Consumer({**SERVERS, "group.id": group,
                             "enable.auto.commit": False})
        try:
            for topic in topics:
                metadata = consumer.list_topics(topic, timeout=TIMEOUT)
                partitions = [TopicPartition(topic, p)
                              for p in metadata.topics[topic].partitions]
                for saved in consumer.committed(partitions, timeout=TIMEOUT):
                    low, high = consumer.get_watermark_offsets(saved, timeout=TIMEOUT)
                    committed = saved.offset if saved.offset >= 0 else low
                    rows.append({"group": group, "topic": topic,
                                 "partition": saved.partition,
                                 "committed": committed, "end": high,
                                 "lag": high - committed})
        finally:
            consumer.close()
    return rows


def dead_letter_count():
    """How many messages are stored in the dead-letter topic."""
    consumer = Consumer({**SERVERS, "group.id": "lag-reader"})
    try:
        metadata = consumer.list_topics(DEAD_LETTER_TOPIC, timeout=TIMEOUT)
        topic = metadata.topics.get(DEAD_LETTER_TOPIC)
        if topic is None or topic.error is not None:
            return 0
        total = 0
        for partition in topic.partitions:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(DEAD_LETTER_TOPIC, partition), timeout=TIMEOUT)
            total += high - low
        return total
    finally:
        consumer.close()