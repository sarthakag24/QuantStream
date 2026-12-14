from collections import deque
from statistics import mean, stdev

WINDOW = 30
MIN_HISTORY = 20
Z_LIMIT = 3.0
DEVIATION_LIMIT = 0.03  # distance from the recent average price
VOLUME_LIMIT = 3.0      # 3 times the recent average volume

history = {}  # symbol -> recent prices, returns and volumes


def detect(symbol, price, volume):
    """Return a list of reasons why this event looks unusual."""
    past = history.setdefault(symbol, {
        "prices": deque(maxlen=WINDOW),
        "returns": deque(maxlen=WINDOW),
        "volumes": deque(maxlen=WINDOW),
    })
    prices, returns, volumes = past["prices"], past["returns"], past["volumes"]
    reasons = []
    new_return = (price - prices[-1]) / prices[-1] if prices else None

    # compare only with the PAST, then add the new event
    if len(returns) >= MIN_HISTORY and stdev(returns) > 0:
        z = (new_return - mean(returns)) / stdev(returns)
        if abs(z) > Z_LIMIT:
            reasons.append(f"return z-score {z:+.1f}")
    if len(prices) >= MIN_HISTORY:
        deviation = price / mean(prices) - 1
        if abs(deviation) > DEVIATION_LIMIT:
            reasons.append(f"price {deviation:+.2%} from average")
        ratio = volume / mean(volumes)
        if ratio > VOLUME_LIMIT:
            reasons.append(f"volume x{ratio:.1f}")

    if new_return is not None:
        returns.append(new_return)
    prices.append(price)
    volumes.append(volume)
    return reasons


if __name__ == "__main__":
    for i in range(25):
        detect("TEST", 100 + (i % 2) * 0.1, 100)
    print(detect("TEST", 103, 500))