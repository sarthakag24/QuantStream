"""Load test: send events at a chosen rate and measure the whole pipeline.

Usage:  python src\\benchmark\\benchmark.py <events> [events_per_second]
        (events_per_second 0 or missing = send as fast as possible)

Latency = time from creating an event to seeing it in PostgreSQL.
The database is checked every POLL seconds, so latency is accurate to about that much.
"""
import json
import math
import random
import sys
import threading
import time
import uuid
from pathlib import Path

import requests
from confluent_kafka import Producer

SRC = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(SRC / "producer"))
sys.path.insert(0, str(SRC / "database"))
from db import connect  # noqa: E402
from market_simulator import make_event, prices  # noqa: E402

TOPIC = "market_events"
POLL = 0.05        # seconds between database checks
TIMEOUT = 60       # give up waiting for missing events after this long
API_LAG_URL = "http://127.0.0.1:8000/lag"


def percentile(sorted_values, percent):
    """Nearest-rank percentile of an already sorted list."""
    rank = math.ceil(percent / 100 * len(sorted_values))
    return sorted_values[max(rank, 1) - 1]


def watch_lag(stop, result):
    """Background thread: remember the biggest storage-team lag seen."""
    while not stop.is_set():
        try:
            groups = requests.get(API_LAG_URL, timeout=5).json()["groups"]
            total = sum(g["lag"] for g in groups if g["group"] == "storage-team")
            result["peak_lag"] = max(result["peak_lag"], total)
        except (requests.RequestException, KeyError, ValueError):
            result["lag_available"] = False
        stop.wait(1)


def send_events(count, rate, sent):
    failures = [0]

    def on_delivery(error, message):
        if error:
            failures[0] += 1

    producer = Producer({"bootstrap.servers": "localhost:9092",
                         "broker.address.family": "v4"})
    start = time.perf_counter()
    for i in range(count):
        if rate:  # keep to the schedule: event i is due at i / rate seconds
            wait = start + i / rate - time.perf_counter()
            if wait > 0:
                time.sleep(wait)
        symbol = random.choice(list(prices))
        event = make_event(symbol)
        sent[uuid.UUID(event["event_id"])] = time.perf_counter()
        while True:
            try:
                producer.produce(TOPIC, key=symbol.encode(),
                                 value=json.dumps(event).encode(),
                                 on_delivery=on_delivery)
                break
            except BufferError:  # local queue full: let it drain
                producer.poll(0.1)
        producer.poll(0)
    producer.flush(30)
    return start, time.perf_counter() - start, failures[0]


def watch_database(sent, sending_done, seen):
    """Background thread: note when each event first shows up in PostgreSQL."""
    conn = connect()
    deadline = None
    while True:
        pending = [i for i in list(sent) if i not in seen]
        if pending:
            rows = conn.execute(
                "SELECT event_id FROM market_events WHERE event_id = ANY(%s)",
                (pending,),
            ).fetchall()
            now = time.perf_counter()
            for (event_id,) in rows:
                seen[event_id] = now
        if sending_done.is_set():
            if deadline is None:
                deadline = time.perf_counter() + TIMEOUT
            if len(seen) == len(sent) or time.perf_counter() > deadline:
                break
        time.sleep(POLL)
    conn.close()


def main():
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 200
    rate = float(sys.argv[2]) if len(sys.argv) > 2 else 0

    lag = {"peak_lag": 0, "lag_available": True}
    stop = threading.Event()
    threading.Thread(target=watch_lag, args=(stop, lag), daemon=True).start()

    sent, seen = {}, {}
    sending_done = threading.Event()
    checker = threading.Thread(target=watch_database,
                               args=(sent, sending_done, seen))
    checker.start()                      # checking runs WHILE we send
    start, produce_seconds, failures = send_events(count, rate, sent)
    sending_done.set()
    checker.join()
    stop.set()

    stored = len(seen)
    missing = count - stored
    latencies = sorted(seen[i] - sent[i] for i in seen)
    last_seen = max(seen.values(), default=start)
    print()
    print(f"Target rate:          {rate:.0f} events/s" if rate else "Target rate:          as fast as possible")
    print(f"Events sent:          {count}  (delivery failures: {failures})")
    print(f"Producer throughput:  {count / produce_seconds:,.0f} events/s")
    print(f"Stored in database:   {stored}/{count}  (missing after {TIMEOUT}s: {missing})")
    if stored:
        print(f"End-to-end rate:      {stored / (last_seen - start):,.0f} events/s")
        print(f"Latency avg:          {sum(latencies) / stored * 1000:,.0f} ms")
        print(f"Latency p50:          {percentile(latencies, 50) * 1000:,.0f} ms")
        print(f"Latency p95:          {percentile(latencies, 95) * 1000:,.0f} ms")
        print(f"Latency max:          {latencies[-1] * 1000:,.0f} ms")
    if lag["lag_available"]:
        print(f"Peak storage-team lag: {lag['peak_lag']} messages")
    else:
        print("Peak lag:             unavailable (is the API running?)")


if __name__ == "__main__":
    main()