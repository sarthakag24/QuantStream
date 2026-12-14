from collections import deque
from statistics import stdev

WINDOW = 3
price_history = {}   # symbol -> last WINDOW prices
return_history = {}  # symbol -> last WINDOW returns


def update(symbol, price):
    prices = price_history.setdefault(symbol, deque(maxlen=WINDOW))
    returns = return_history.setdefault(symbol, deque(maxlen=WINDOW))

    simple_return = None
    if prices:
        previous = prices[-1]
        simple_return = (price - previous) / previous
        returns.append(simple_return)

    prices.append(price)

    moving_average = None
    if len(prices) == WINDOW:
        moving_average = sum(prices) / WINDOW

    volatility = None
    if len(returns) == WINDOW:
        volatility = stdev(returns)

    return simple_return, moving_average, volatility


if __name__ == "__main__":
    for price in [100, 106, 103.88, 105.9576]:
        print(price, update("B", price))