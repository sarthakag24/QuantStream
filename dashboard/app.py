import pandas as pd
import plotly.express as px
import streamlit as st

from api_client import get

st.set_page_config(page_title="QuantStream", layout="wide")
st.title("QuantStream")
st.caption("Simulated market data. Not real prices.")

PAGES = ["Market Overview", "Stock Analytics", "Portfolio Risk", "System Monitoring"]
page = st.sidebar.radio("Page", PAGES)
st.sidebar.button("Refresh")  # any click reruns the page with fresh data


def to_frame(rows, time_column):
    frame = pd.DataFrame(rows)
    frame[time_column] = pd.to_datetime(frame[time_column])
    return frame.sort_values(time_column)


def load_stocks():
    stocks = get("/stocks")
    if stocks is None:
        st.error("Cannot reach the API. Is uvicorn running on port 8000?")
        return None
    if not stocks:
        st.info("No data yet. Run the producer first.")
        return None
    return stocks


def market_overview():
    st.header("Market Overview")
    stocks = load_stocks()
    if stocks is None:
        return

    columns = st.columns(len(stocks))
    for column, stock in zip(columns, stocks):
        column.metric(stock["symbol"], f"{stock['price']:,.2f}")

    symbol = st.selectbox("Stock", [stock["symbol"] for stock in stocks])
    history = get(f"/stocks/{symbol}/history", limit=200)
    if history:
        frame = to_frame(history, "event_time")
        figure = px.line(frame, x="event_time", y="price", title=f"{symbol} price")
        st.plotly_chart(figure, width="stretch")

    st.subheader("Recent alerts")
    alerts = get("/alerts", limit=10)
    if alerts:
        st.dataframe(pd.DataFrame(alerts), width="stretch")
    else:
        st.write("No alerts yet.")


def stock_analytics():
    st.header("Stock Analytics")
    stocks = load_stocks()
    if stocks is None:
        return

    symbol = st.selectbox("Stock", [stock["symbol"] for stock in stocks])
    rows = get(f"/analytics/{symbol}", limit=200)
    if not rows:
        st.info("No analytics for this stock yet. Run the analytics consumer.")
        return
    frame = to_frame(rows, "event_time")

    st.plotly_chart(
        px.line(frame, x="event_time", y="moving_average",
                title="3-event moving average"),
        width="stretch",
    )
    left, right = st.columns(2)
    left.plotly_chart(
        px.line(frame, x="event_time", y="simple_return", title="Simple return"),
        width="stretch",
    )
    right.plotly_chart(
        px.line(frame, x="event_time", y="volatility", title="Rolling volatility"),
        width="stretch",
    )


def portfolio_risk():
    st.header("Portfolio Risk")
    portfolio = get("/portfolio")
    if portfolio is None:
        st.error("Cannot reach the API. Is uvicorn running on port 8000?")
        return

    st.subheader("Holdings")
    st.dataframe(pd.DataFrame(portfolio["holdings"]), width="stretch")

    latest = get("/risk/latest")
    if not latest:
        st.info("No risk data yet. Run the risk consumer.")
        return

    columns = st.columns(4)
    columns[0].metric("Value", f"{latest['portfolio_value']:,.2f}")
    columns[1].metric("Unrealized P&L", f"{latest['pnl']:+,.2f}")
    columns[2].metric("Max drawdown", f"{latest['max_drawdown']:.2%}")
    var = latest["var_95"]
    columns[3].metric("95% one-step VaR", "not enough data" if var is None else f"{var:,.2f}")
    st.caption("VaR is not a guarantee: losses can exceed it. It also assumes "
               "the past repeats, and this data is simulated.")

    history = get("/risk/history", limit=300)
    if history:
        frame = to_frame(history, "created_at")
        st.plotly_chart(
            px.line(frame, x="created_at", y="portfolio_value",
                    title="Portfolio value"),
            width="stretch",
        )
        st.plotly_chart(
            px.line(frame, x="created_at", y="max_drawdown",
                    title="Maximum drawdown"),
            width="stretch",
        )


def system_monitoring():
    st.header("System Monitoring")
    metrics = get("/metrics")
    if metrics is None:
        st.error("Cannot reach the API. Is uvicorn running on port 8000?")
        return

    columns = st.columns(4)
    columns[0].metric("Events stored", f"{metrics['events']:,}")
    columns[1].metric("Analytics rows", f"{metrics['analytics_rows']:,}")
    columns[2].metric("Alerts", f"{metrics['alerts']:,}")
    columns[3].metric("Risk rows", f"{metrics['risk_rows']:,}")

    age = metrics["seconds_since_last_event"]
    if age is None:
        st.warning("No events stored yet.")
    elif age < 60:
        st.success(f"Data is fresh: last event {age:.0f} seconds ago.")
    else:
        st.warning(f"No new events for {age / 60:.0f} minutes. Is the producer running?")

    lag = get("/lag")
    if lag is None:
        st.warning("Consumer lag unavailable. Is Kafka running?")
    else:
        st.metric("Dead-lettered messages", lag["dead_letters"])
        frame = pd.DataFrame(lag["groups"])
        summary = frame.groupby(["group", "topic"], as_index=False)["lag"].sum()
        st.subheader("Consumer lag (messages waiting to be processed)")
        st.dataframe(summary, width="stretch")
        st.plotly_chart(
            px.bar(summary, x="group", y="lag", color="topic",
                   title="Lag per consumer group"),
            width="stretch",
        )
    st.caption("Throughput and latency will be added in Phase 11.")

    

if page == "Market Overview":
    market_overview()
elif page == "Stock Analytics":
    stock_analytics()
elif page == "Portfolio Risk":
    portfolio_risk()
else:
    system_monitoring()