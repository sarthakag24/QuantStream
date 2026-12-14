from collections import deque

WINDOW = 3
history = {}  # symbol -> last WINDOW prices


def update(symbol, price):
    prices = history.setdefault(symbol, deque(maxlen=WINDOW))

    simple_return = None
    if prices:
        previous = prices[-1]
        simple_return = (price - previous) / previous

    prices.append(price)

    moving_average = None
    if len(prices) == WINDOW:
        moving_average = sum(prices) / WINDOW

    return simple_return, moving_average


if __name__ == "__main__":
    for price in [1500, 1530, 1515]:
        print(price, update("INFY", price))