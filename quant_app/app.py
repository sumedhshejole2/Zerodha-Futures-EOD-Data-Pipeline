"""Streamlit Quant Research application for Zerodha futures data."""

from __future__ import annotations

from datetime import date, timedelta

import pandas as pd
import streamlit as st

from data_access import list_symbols, load_futures_history

st.set_page_config(
    page_title="Zerodha Futures Quant Research",
    page_icon="📈",
    layout="wide",
)

st.title("Zerodha Futures Quant Research")
st.caption("Amazon Redshift-backed futures contract analysis")


@st.cache_data(ttl=300)
def cached_symbols() -> list[str]:
    return list_symbols()


@st.cache_data(ttl=120)
def cached_history(
    symbol: str,
    start_date: str,
    end_date: str,
    contract_type: str,
) -> pd.DataFrame:
    return load_futures_history(symbol, start_date, end_date, contract_type)


try:
    symbols = cached_symbols()
except Exception as exc:
    st.error(f"Unable to load symbols: {exc}")
    st.stop()

if not symbols:
    st.warning("No futures symbols are available in Redshift.")
    st.stop()

with st.sidebar:
    st.header("Research filters")
    selected_symbol = st.selectbox("Symbol", symbols)
    selected_contract = st.selectbox(
        "Contract type",
        ["ALL", "I", "II", "III"],
        index=1,
    )
    default_end = date.today()
    default_start = default_end - timedelta(days=365)
    selected_start = st.date_input("Start date", default_start)
    selected_end = st.date_input("End date", default_end)
    run_query = st.button("Run analysis", type="primary", use_container_width=True)

if selected_start > selected_end:
    st.error("Start date cannot be later than end date.")
    st.stop()

if run_query or "research_loaded" not in st.session_state:
    st.session_state["research_loaded"] = True
    try:
        data = cached_history(
            selected_symbol,
            selected_start.isoformat(),
            selected_end.isoformat(),
            selected_contract,
        )
    except Exception as exc:
        st.error(f"Query failed: {exc}")
        st.stop()
    st.session_state["research_data"] = data

frame = st.session_state.get("research_data", pd.DataFrame()).copy()
if frame.empty:
    st.info("No records match the selected filters.")
    st.stop()

frame["market_datetime"] = pd.to_datetime(frame["market_datetime"], errors="coerce")
frame["trade_date"] = pd.to_datetime(frame["trade_date"], errors="coerce")
frame["expiry_date"] = pd.to_datetime(frame["expiry_date"], errors="coerce")
for column in [
    "open_price",
    "high_price",
    "low_price",
    "close_price",
    "volume",
    "open_interest",
    "days_to_expiry",
]:
    frame[column] = pd.to_numeric(frame[column], errors="coerce")

frame = frame.sort_values(["market_datetime", "expiry_date"])
frame["daily_return_pct"] = frame.groupby("ticker")["close_price"].pct_change() * 100
frame["open_interest_change"] = frame.groupby("ticker")["open_interest"].diff()

latest = frame.dropna(subset=["market_datetime"]).iloc[-1]
metric_columns = st.columns(5)
metric_columns[0].metric("Latest close", f"{latest['close_price']:,.2f}")
metric_columns[1].metric("Latest volume", f"{latest['volume']:,.0f}")
metric_columns[2].metric("Open interest", f"{latest['open_interest']:,.0f}")
metric_columns[3].metric("Days to expiry", f"{latest['days_to_expiry']:,.0f}")
metric_columns[4].metric("Rows", f"{len(frame):,}")

st.subheader("Closing price")
price_chart = frame.pivot_table(
    index="market_datetime",
    columns="ticker",
    values="close_price",
    aggfunc="last",
)
st.line_chart(price_chart)

st.subheader("Open interest")
oi_chart = frame.pivot_table(
    index="market_datetime",
    columns="ticker",
    values="open_interest",
    aggfunc="last",
)
st.line_chart(oi_chart)

st.subheader("Contract data")
st.dataframe(
    frame,
    use_container_width=True,
    hide_index=True,
    column_order=[
        "market_datetime",
        "ticker",
        "contract_type",
        "expiry_date",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "volume",
        "open_interest",
        "days_to_expiry",
        "daily_return_pct",
        "open_interest_change",
    ],
)
