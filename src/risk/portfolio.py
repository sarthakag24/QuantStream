# symbol -> (quantity, buy price)
HOLDINGS = {"INFY": (10, 1500.0), "TCS": (5, 4100.0)}


def value_and_pnl(latest_prices, holdings=HOLDINGS):
    """Return (value, pnl), or None until every holding has a price."""
    if any(symbol not in latest_prices for symbol in holdings):
        return None

    value = sum(qty * latest_prices[s] for s, (qty, _) in holdings.items())
    cost = sum(qty * buy for qty, buy in holdings.values())
    return value, value - cost


if __name__ == "__main__":
    print(value_and_pnl({"INFY": 1520, "TCS": 4060}))