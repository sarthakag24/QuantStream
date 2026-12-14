def update_drawdown(value, peak, max_drawdown):
    """Return the new (peak, max_drawdown) after seeing one value."""
    peak = max(peak, value)
    drawdown = (peak - value) / peak
    return peak, max(max_drawdown, drawdown)


if __name__ == "__main__":
    peak, max_drawdown = 0, 0
    for value in [100, 80, 150, 120, 130]:
        peak, max_drawdown = update_drawdown(value, peak, max_drawdown)
    print(f"{max_drawdown:.0%}")