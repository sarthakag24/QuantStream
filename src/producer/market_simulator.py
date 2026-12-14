import json
import random
import time
import uuid
from datetime import datetime, timezone

prices = {"INFY": 1500.0, "TCS": 4100.0, "WIPRO": 300.0, "HDFC": 1700.0}


def make_event(symbol):
    change = random.gauss(0, 0.001)
    prices[symbol] = prices[symbol] * (1 + change)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "trade",
        "symbol": symbol,
        "price": round(prices[symbol], 2),
        "volume": random.randint(10, 1000),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


if __name__ == "__main__":
    for _ in range(10):
        symbol = random.choice(list(prices))
        print(json.dumps(make_event(symbol)))
        time.sleep(0.5)