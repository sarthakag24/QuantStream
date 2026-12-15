import pandas as pd
import plotly.express as px
import streamlit as st

from api_client import get

st.set_page_config(page_title="QuantStream", layout="wide")
st.title("QuantStream")
st.caption("Simulated market data. Not real prices.")

page = st.sidebar.radio("Page", ["Market Overview"])


def market_overview():
    st.header("Market Overview")

    stocks = get("/stocks")
    if stocks is None:
        st.error("Cannot reach the API. Is uvicorn running on port 8000?")
        return
    if not stocks:
        st.info("No data yet. Run the producer first.")
        return

    columns = st.columns(len(stocks))
    for column, stock in zip(columns, stocks):
        column.metric(stock["symbol"], f"{stock['price']:,.2f}")

    symbol = st.selectbox("Stock", [stock["symbol"] for stock in stocks])
    history = get(f"/stocks/{symbol}/history", limit=200)
    if history:
        frame = pd.DataFrame(history)
        frame["event_time"] = pd.to_datetime(frame["event_time"])
        figure = px.line(frame.sort_values("event_time"),
                         x="event_time", y="price", title=f"{symbol} price")
        st.plotly_chart(figure, width="stretch")

    st.subheader("Recent alerts")
    alerts = get("/alerts", limit=10)
    if alerts:
        st.dataframe(pd.DataFrame(alerts), width="stretch")
    else:
        st.write("No alerts yet.")


if page == "Market Overview":
    market_overview()