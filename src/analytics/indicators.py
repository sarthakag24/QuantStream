import math
from collections import deque
from statistics import stdev

WINDOW = 3
SPIKE_RATIO = 2.0

price_history = {}   # symbol -> last WINDOW prices
return_history = {}  # symbol -> last WINDOW returns
volume_history = {}  # symbol -> last WINDOW volumes


def update(symbol, price, volume):
    prices = price_history.setdefault(symbol, deque(maxlen=WINDOW))
    returns = return_history.setdefault(symbol, deque(maxlen=WINDOW))
    volumes = volume_history.setdefault(symbol, deque(maxlen=WINDOW))

    result = {}

    if prices:
        previous = prices[-1]
        result["return"] = (price - previous) / previous
        result["log_return"] = math.log(price / previous)
        returns.append(result["return"])

    # compare with PAST volumes, before adding the current one
    if len(volumes) == WINDOW:
        result["volume_ratio"] = volume / (sum(volumes) / WINDOW)
        result["spike"] = result["volume_ratio"] > SPIKE_RATIO

    prices.append(price)
    volumes.append(volume)

    if len(prices) == WINDOW:
        result["ma"] = sum(prices) / WINDOW
    if len(returns) == WINDOW:
        result["volatility"] = stdev(returns)

    return result


if __name__ == "__main__":
    for price, volume in [(200, 50), (220, 100), (200, 150), (200, 250)]:
        print(price, volume, update("TEST", price, volume))