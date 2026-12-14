MIN_RETURNS = 20
TAIL_PERCENT = 5  # 95% VaR looks at the worst 5%


def historical_var(returns, portfolio_value):
    """Return the VaR in rupees, or None if there is too little history."""
    if len(returns) < MIN_RETURNS:
        return None

    ordered = sorted(returns)  # worst first
    tail_count = len(ordered) * TAIL_PERCENT // 100
    cutoff = ordered[tail_count - 1]
    return max(0.0, -cutoff * portfolio_value)


if __name__ == "__main__":
    sample = [-0.03, -0.02] + [0.01] * 18
    print(historical_var(sample, 35000))