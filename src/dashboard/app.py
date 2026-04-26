import streamlit as st
import pandas as pd
import sqlite3
import plotly.graph_objects as go
import plotly.express as px
from datetime import datetime
import time

# --- Configuration ---
DB_PATH = "data/stocks.db"
REFRESH_INTERVAL = 2  # seconds
STOCKS = ["AAPL", "GOOGL", "MSFT", "TSLA", "NVDA"]

# --- Page Setup ---
st.set_page_config(
    page_title="Real-Time Stock Analytics",
    page_icon="📈",
    layout="wide"
)

st.title("📈 Real-Time Stock Streaming Analytics")
st.caption(f"Live data via Apache Kafka | Last updated: {datetime.utcnow().strftime('%H:%M:%S')} UTC")

# --- Data Fetching ---
def get_latest_ticks(limit=200):
    try:
        conn = sqlite3.connect(DB_PATH)
        df = pd.read_sql_query(f"""
            SELECT * FROM stock_ticks 
            ORDER BY id DESC 
            LIMIT {limit}
        """, conn)
        conn.close()
        df["timestamp"] = pd.to_datetime(df["timestamp"])
        return df.sort_values("timestamp")
    except Exception as e:
        st.error(f"Database error: {e}")
        return pd.DataFrame()

def get_latest_price(df, symbol):
    filtered = df[df["symbol"] == symbol]
    if filtered.empty:
        return None, None
    latest = filtered.iloc[-1]
    return latest["price"], latest["change_pct"]

def get_anomaly_count(df, symbol):
    filtered = df[(df["symbol"] == symbol) & (df["is_anomaly"] == 1)]
    return len(filtered)

# --- Main Dashboard ---
def render_dashboard(selected_stock):
    df = get_latest_ticks()

    if df.empty:
        st.warning("⏳ Waiting for data... Make sure producer and consumer are running.")
        return

    # --- Top Metrics Row ---
    st.subheader("Live Prices")
    cols = st.columns(len(STOCKS))

    for i, symbol in enumerate(STOCKS):
        price, change_pct = get_latest_price(df, symbol)
        anomalies = get_anomaly_count(df, symbol)

        with cols[i]:
            if price:
                delta_color = "normal"
                st.metric(
                    label=f"{symbol}",
                    value=f"${price:,.2f}",
                    delta=f"{change_pct:+.4f}%",
                )
                if anomalies > 0:
                    st.caption(f"🚨 {anomalies} anomalies detected")
                else:
                    st.caption("✅ No anomalies")

    st.divider()

    # --- Stock Price Chart ---
    st.subheader("Price History")

    stock_df = df[df["symbol"] == selected_stock].copy()

    if not stock_df.empty:
        fig = go.Figure()

        # Price line
        fig.add_trace(go.Scatter(
            x=stock_df["timestamp"],
            y=stock_df["price"],
            mode="lines",
            name="Price",
            line=dict(color="#00b4d8", width=2)
        ))

        # Anomaly markers
        anomalies_df = stock_df[stock_df["is_anomaly"] == 1]
        if not anomalies_df.empty:
            fig.add_trace(go.Scatter(
                x=anomalies_df["timestamp"],
                y=anomalies_df["price"],
                mode="markers",
                name="Anomaly",
                marker=dict(color="red", size=10, symbol="x")
            ))

        fig.update_layout(
            height=400,
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            font=dict(color="white"),
            xaxis=dict(gridcolor="#333"),
            yaxis=dict(gridcolor="#333"),
            legend=dict(bgcolor="rgba(0,0,0,0)")
        )

        st.plotly_chart(fig, use_container_width=True)

    st.divider()

    # --- Z-Score Chart ---
    st.subheader("Z-Score (Anomaly Signal)")
    if not stock_df.empty:
        fig2 = go.Figure()

        fig2.add_trace(go.Scatter(
            x=stock_df["timestamp"],
            y=stock_df["z_score"],
            mode="lines",
            name="Z-Score",
            line=dict(color="#90e0ef", width=2)
        ))

        # Threshold line
        fig2.add_hline(
            y=2.5,
            line_dash="dash",
            line_color="red",
            annotation_text="Anomaly Threshold (2.5)"
        )

        fig2.update_layout(
            height=300,
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            font=dict(color="white"),
            xaxis=dict(gridcolor="#333"),
            yaxis=dict(gridcolor="#333"),
        )

        st.plotly_chart(fig2, use_container_width=True)

    st.divider()

    # --- Recent Anomalies Table ---
    st.subheader("🚨 Recent Anomalies")
    anomalies_all = df[df["is_anomaly"] == 1].sort_values("timestamp", ascending=False).head(10)

    if anomalies_all.empty:
        st.info("No anomalies detected yet — data is still warming up.")
    else:
        st.dataframe(
            anomalies_all[["timestamp", "symbol", "price", "change_pct", "z_score"]],
            use_container_width=True
        )

# --- Stock Selector (outside loop) ---
selected_stock = st.selectbox("Select Stock", STOCKS, key="stock_selector")

# --- Auto Refresh Loop ---
placeholder = st.empty()

while True:
    with placeholder.container():
        render_dashboard(selected_stock)
    time.sleep(REFRESH_INTERVAL)