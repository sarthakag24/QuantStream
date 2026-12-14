import json
import random
import time
import uuid
from datetime import datetime, timezone

prices = {"INFY": 1500.0, "TCS": 4100.0, "WIPRO": 300.0, "HDFC": 1700.0}
SHOCK_CHANCE = 0.03  # about 3 in 100 events are made unusual on purpose


def make_event(symbol):
    change = random.gauss(0, 0.001)
    volume = random.randint(10, 1000)
    if random.random() < SHOCK_CHANCE:
        change += random.choice([-0.02, 0.02])
        volume *= 5
    prices[symbol] = prices[symbol] * (1 + change)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "trade",
        "symbol": symbol,
        "price": round(prices[symbol], 2),
        "volume": volume,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


if __name__ == "__main__":
    for _ in range(10):
        symbol = random.choice(list(prices))
        print(json.dumps(make_event(symbol)))
        time.sleep(0.5)