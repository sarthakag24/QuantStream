import math

import pytest

import correlation as corr
import indicators
from drawdown import update_drawdown
from portfolio import value_and_pnl
from var import historical_var


@pytest.fixture(autouse=True)
def clean_state():
    for store in (indicators.price_history, indicators.return_history,
                  indicators.volume_history, corr.latest, corr.previous):
        store.clear()
    for samples in corr.samples.values():
        samples.clear()


# ---------- returns, moving average, volatility, volume spike ----------

def test_simple_and_log_return():
    indicators.update("X", 200, 10)
    result = indicators.update("X", 220, 10)
    assert result["return"] == pytest.approx(0.10)
    assert result["log_return"] == pytest.approx(math.log(1.1))


def test_first_event_has_no_return():
    assert "return" not in indicators.update("X", 100, 10)


def test_moving_average_needs_full_window():
    indicators.update("X", 10, 1)
    assert "ma" not in indicators.update("X", 20, 1)       # only 2 prices
    assert indicators.update("X", 30, 1)["ma"] == pytest.approx(20)
    assert indicators.update("X", 40, 1)["ma"] == pytest.approx(30)  # 20,30,40


def test_flat_prices_have_zero_volatility():
    result = {}
    for _ in range(5):
        result = indicators.update("X", 100, 1)
    assert result["volatility"] == 0


def test_volume_spike_flag():
    for _ in range(3):
        indicators.update("X", 100, 100)
    assert indicators.update("X", 100, 250)["spike"] is True
    assert indicators.update("X", 100, 100)["spike"] is False


def test_symbols_do_not_mix():
    indicators.update("A", 100, 1)
    assert "return" not in indicators.update("B", 500, 1)


# ---------- portfolio ----------

def test_portfolio_value_and_pnl():
    assert value_and_pnl({"INFY": 1520, "TCS": 4060}) == (35500, 0)


def test_portfolio_waits_for_all_prices():
    assert value_and_pnl({"INFY": 1520}) is None


# ---------- VaR ----------

def test_var_known_answer():
    sample = [-0.03, -0.02] + [0.01] * 18   # 20 returns, worst 5% = 1 value
    assert historical_var(sample, 35000) == pytest.approx(1050)


def test_var_too_little_history():
    assert historical_var([-0.01] * 19, 1000) is None


def test_var_never_negative():
    assert historical_var([0.01] * 20, 1000) == 0.0


# ---------- drawdown ----------

def test_max_drawdown_example():
    peak, worst = 0, 0
    for value in [100, 80, 150, 120, 130]:
        peak, worst = update_drawdown(value, peak, worst)
    assert worst == pytest.approx(0.20)
    assert peak == 150


def test_rising_values_have_no_drawdown():
    peak, worst = 0, 0
    for value in [1, 2, 3]:
        peak, worst = update_drawdown(value, peak, worst)
    assert worst == 0


# ---------- correlation ----------

def feed(a_prices, b_prices):
    for a, b in zip(a_prices, b_prices):
        corr.add_price("INFY", a)
        corr.add_price("TCS", b)


def test_correlation_none_until_enough_samples():
    feed([100, 101, 102], [200, 202, 204])
    assert corr.current_correlation() is None


def test_perfectly_correlated():
    a = [100 * 1.01 ** i * (1 + 0.005 * (i % 3)) for i in range(30)]
    b = [x * 2 for x in a]
    feed(a, b)
    assert corr.current_correlation() == pytest.approx(1.0)


def test_flat_stock_gives_none():
    a = [100 + (i % 4) for i in range(30)]
    feed(a, [200] * 30)
    assert corr.current_correlation() is None