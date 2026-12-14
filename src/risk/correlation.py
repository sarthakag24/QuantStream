from collections import deque
from statistics import StatisticsError, correlation

MIN_SAMPLES = 20
SYMBOLS = ("INFY", "TCS")

latest = {}          # newest price of each stock since the last sample
previous = {}        # prices used in the last sample
samples = {s: deque(maxlen=100) for s in SYMBOLS}  # paired returns


def add_price(symbol, price):
    """Take one paired return each time BOTH stocks have a new price."""
    if symbol not in SYMBOLS:
        return
    latest[symbol] = price
    if len(latest) < len(SYMBOLS):
        return

    if previous:
        for s in SYMBOLS:
            samples[s].append((latest[s] - previous[s]) / previous[s])
    previous.update(latest)
    latest.clear()


def current_correlation():
    first, second = (samples[s] for s in SYMBOLS)
    if len(first) < MIN_SAMPLES:
        return None
    try:
        return correlation(first, second)
    except StatisticsError:  # one stock did not move at all
        return None


if __name__ == "__main__":
    print(f"{correlation([1, 2, 3], [2, 4, 6]):.2f}")