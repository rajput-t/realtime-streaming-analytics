"""Live Streamlit dashboard for the Kafka stock-tick pipeline.

Reads the SQLite table written by src/consumer/stock_consumer.py and re-renders
on a timer with st.fragment, so only the data panels refresh, not the page.
"""

import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # make src/ importable
from common import config  # noqa: E402

# --- Configuration ---
DB_PATH = config.DB_PATH
STOCKS = list(config.STOCKS)
Z_WINDOW = config.Z_WINDOW
Z_THRESHOLD = config.Z_THRESHOLD

# Columns added after the first release; older databases get NULL / 0.
OPTIONAL_COLUMNS = {"is_injected": "0", "band_low": "NULL", "band_high": "NULL"}

WINDOWS = {"1 min": 60, "5 min": 300, "15 min": 900, "1 hour": 3600}
REFRESH_OPTIONS = [1, 2, 5, 10]
LIVE_MAX_AGE_S = 10  # newest tick younger than this -> pipeline is live
THROUGHPUT_SPAN_S = 10

# Chart tokens per theme. Series colours are validated for colour-vision
# deficiency against each surface; colour follows the symbol everywhere.
TOKENS = {
    "dark": {
        "series": ["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b"],
        "ink": "#e6e8eb",
        "ink2": "#9c9c9c",
        "grid": "#232831",
        "axis": "#474747",
        "surface": "#0e1117",
        "hover_bg": "#171b24",
        "critical": "#dc3c3d",
        "critical_fill": "rgba(220, 60, 61, 0.10)",
    },
    "light": {
        "series": ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac"],
        "ink": "#191919",
        "ink2": "#666666",
        "grid": "#e7e7e7",
        "axis": "#c2c2c2",
        "surface": "#ffffff",
        "hover_bg": "#ffffff",
        "critical": "#dc3c3d",
        "critical_fill": "rgba(220, 60, 61, 0.08)",
    },
}


# --- Page Setup ---
st.set_page_config(
    page_title="Real-Time Stock Analytics",
    page_icon=":material/monitoring:",
    layout="wide",
)
st.html(
    """
    <style>
      [data-testid="stMainBlockContainer"] { padding-top: 2.25rem; padding-bottom: 2rem; }
      [data-testid="stMetricValue"] { font-variant-numeric: normal; }
    </style>
    """
)


# --- Helpers ---
def theme_tokens() -> dict:
    mode = st.context.theme.type or "dark"
    return TOKENS.get(mode, TOKENS["dark"])


def symbol_colors(tokens: dict) -> dict:
    return dict(zip(STOCKS, tokens["series"]))


def rgba(hex_color: str, alpha: float) -> str:
    h = hex_color.lstrip("#")
    r, g, b = (int(h[i : i + 2], 16) for i in (0, 2, 4))
    return f"rgba({r}, {g}, {b}, {alpha})"


def humanize_seconds(seconds: float) -> str:
    s = max(0, int(seconds))
    for unit, size in (("d", 86_400), ("h", 3_600), ("min", 60)):
        if s >= size:
            return f"{s // size} {unit}"
    return f"{s} s"


def plural(n: int, singular: str, plural_form: str) -> str:
    return f"{n} {singular if n == 1 else plural_form}"


# --- Data Fetching ---
def load_window(window_s: int) -> tuple[pd.DataFrame, pd.Timestamp | None]:
    """Ticks from the last `window_s` seconds of data, anchored on the newest tick.

    band_low / band_high are written by the consumer: the price range each tick
    was expected to land in, so the chart shows exactly what the detector used.
    """
    uri = f"{DB_PATH.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=2)) as conn:
        row = conn.execute(
            "SELECT timestamp FROM stock_ticks ORDER BY id DESC LIMIT 1"
        ).fetchone()
        if row is None:
            return pd.DataFrame(), None

        existing = {r[1] for r in conn.execute("PRAGMA table_info(stock_ticks)")}
        optional = ", ".join(
            name if name in existing else f"{default} AS {name}"
            for name, default in OPTIONAL_COLUMNS.items()
        )
        latest = pd.Timestamp(row[0])
        start = latest - pd.Timedelta(seconds=window_s)
        df = pd.read_sql_query(
            f"""
            SELECT symbol, price, change_pct, volume, timestamp, is_anomaly, z_score,
                   {optional}
            FROM stock_ticks
            WHERE timestamp >= ?
            ORDER BY id
            """,
            conn,
            params=(start.isoformat(),),
        )

    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df["is_injected"] = df["is_injected"].fillna(0).astype(int)
    return df, latest


# --- Chart builders ---
def _axis(tokens: dict, **extra) -> dict:
    return dict(
        showgrid=True,
        gridcolor=tokens["grid"],
        gridwidth=1,
        showline=True,
        linecolor=tokens["axis"],
        zeroline=False,
        automargin=True,
        ticks="",
        tickfont=dict(color=tokens["ink2"], size=11),
        title_font=dict(color=tokens["ink2"], size=11),
        showspikes=True,
        spikemode="across",
        spikesnap="cursor",
        spikethickness=1,
        spikedash="solid",
        spikecolor=tokens["axis"],
        **extra,
    )


def _layout(tokens: dict, height: int, uirevision: str) -> dict:
    return dict(
        template="none",
        height=height,
        margin=dict(l=8, r=8, t=36, b=8),
        paper_bgcolor=tokens["surface"],
        plot_bgcolor=tokens["surface"],
        font=dict(color=tokens["ink2"], size=12),
        hovermode="x unified",
        hoverlabel=dict(
            bgcolor=tokens["hover_bg"],
            bordercolor=tokens["grid"],
            font=dict(color=tokens["ink"], size=12),
        ),
        legend=dict(
            orientation="h",
            x=0,
            y=1.0,
            yanchor="bottom",
            bgcolor="rgba(0,0,0,0)",
            font=dict(color=tokens["ink2"], size=12),
            traceorder="normal",
        ),
        uirevision=uirevision,
    )


def detail_chart(sdf: pd.DataFrame, symbol: str, tokens: dict, uirevision: str) -> go.Figure:
    """Price with the range the detector expected, over a |Z| panel, on one time axis."""
    color = symbol_colors(tokens)[symbol]
    anomalies = sdf[sdf["is_anomaly"] == 1]
    injected = sdf[sdf["is_injected"] == 1]
    has_band = sdf["band_low"].notna().any()
    dot_ring = dict(color=tokens["surface"], width=2)
    injected_marker = dict(symbol="circle-open", size=17, color=tokens["ink"], line=dict(width=1.5))
    # Flags live on the hovered tick itself, so the unified tooltip never pulls
    # in a neighbouring marker.
    flag = (
        sdf["is_anomaly"].map({1: "  ⚠ anomaly"}).fillna("")
        + sdf["is_injected"].map({1: "  ⚡ injected jump"}).fillna("")
    )

    fig = make_subplots(
        rows=2, cols=1, shared_xaxes=True, row_heights=[0.7, 0.3], vertical_spacing=0.07
    )

    if has_band:
        # Expected range: lower edge (invisible) + upper edge filled down to it.
        fig.add_trace(
            go.Scatter(
                x=sdf["timestamp"], y=sdf["band_low"], mode="lines", line=dict(width=0),
                hoverinfo="skip", showlegend=False,
            ),
            row=1, col=1,
        )
        fig.add_trace(
            go.Scatter(
                x=sdf["timestamp"], y=sdf["band_high"], mode="lines", line=dict(width=0),
                fill="tonexty", fillcolor=rgba(color, 0.18),
                name=f"Expected range (±{Z_THRESHOLD:g}σ)", hoverinfo="skip", legendrank=2,
            ),
            row=1, col=1,
        )
    fig.add_trace(
        go.Scatter(
            x=sdf["timestamp"], y=sdf["price"], mode="lines",
            line=dict(color=color, width=2), name=symbol, legendrank=1,
            customdata=flag, hovertemplate="$%{y:,.2f}%{customdata}",
        ),
        row=1, col=1,
    )
    fig.add_trace(
        go.Scatter(
            x=anomalies["timestamp"], y=anomalies["price"], mode="markers",
            marker=dict(color=tokens["critical"], size=10, line=dot_ring),
            name="Anomaly (flagged)", hoverinfo="skip", legendrank=3,
        ),
        row=1, col=1,
    )
    if not injected.empty:
        fig.add_trace(
            go.Scatter(
                x=injected["timestamp"], y=injected["price"], mode="markers",
                marker=injected_marker, name="Injected jump", hoverinfo="skip", legendrank=4,
            ),
            row=1, col=1,
        )

    # |Z| panel.
    z_top = max(Z_THRESHOLD * 1.6, float(sdf["z_score"].max() or 0) * 1.15)
    fig.add_hrect(
        y0=Z_THRESHOLD, y1=z_top, fillcolor=tokens["critical_fill"], line_width=0,
        row=2, col=1,
    )
    fig.add_trace(
        go.Scatter(
            x=[sdf["timestamp"].iloc[0], sdf["timestamp"].iloc[-1]], y=[Z_THRESHOLD] * 2,
            mode="lines", line=dict(color=tokens["critical"], width=1, dash="dash"),
            name=f"|Z| threshold ({Z_THRESHOLD:g})", hoverinfo="skip", legendrank=5,
        ),
        row=2, col=1,
    )
    fig.add_trace(
        go.Scatter(
            x=sdf["timestamp"], y=sdf["z_score"], mode="lines",
            line=dict(color=tokens["ink2"], width=1.5), name="|Z|",
            customdata=flag, hovertemplate="%{y:.2f}%{customdata}", showlegend=False,
        ),
        row=2, col=1,
    )
    fig.add_trace(
        go.Scatter(
            x=anomalies["timestamp"], y=anomalies["z_score"], mode="markers",
            marker=dict(color=tokens["critical"], size=8, line=dot_ring),
            hoverinfo="skip", showlegend=False,
        ),
        row=2, col=1,
    )
    if not injected.empty:
        fig.add_trace(
            go.Scatter(
                x=injected["timestamp"], y=injected["z_score"], mode="markers",
                marker={**injected_marker, "size": 14}, hoverinfo="skip", showlegend=False,
            ),
            row=2, col=1,
        )
    fig.update_layout(**_layout(tokens, 470, uirevision))
    fig.update_xaxes(**_axis(tokens))
    fig.update_xaxes(title_text="Time (UTC)", row=2, col=1)
    fig.update_yaxes(**_axis(tokens, tickprefix="$", tickformat=",.2f"), row=1, col=1)
    fig.update_yaxes(**_axis(tokens, title_text="|Z|", range=[0, z_top]), row=2, col=1)
    return fig


def overview_chart(df: pd.DataFrame, tokens: dict, uirevision: str) -> go.Figure:
    """% change since the start of the window, all symbols on one shared axis."""
    colors = symbol_colors(tokens)
    fig = go.Figure()
    ends = []

    for symbol in STOCKS:
        s = df[df["symbol"] == symbol]
        if s.empty:
            continue
        pct = (s["price"] / s["price"].iloc[0] - 1) * 100
        fig.add_trace(
            go.Scatter(
                x=s["timestamp"], y=pct, mode="lines", name=symbol,
                line=dict(color=colors[symbol], width=2),
                hovertemplate="%{y:+.2f}%",
            )
        )
        ends.append((float(pct.iloc[-1]), symbol, s["timestamp"].iloc[-1]))

    if not ends:
        return fig

    # Direct labels at each line end, nudged apart so they never overlap.
    y_vals = [v for v, *_ in ends]
    span = (max(y_vals) - min(y_vals)) or 1.0
    min_gap = max(span * 0.12, 0.02)
    last_y = None
    for value, symbol, ts in sorted(ends):
        y = value if last_y is None else max(value, last_y + min_gap)
        last_y = y
        fig.add_trace(
            go.Scatter(
                x=[ts], y=[value], mode="markers", showlegend=False, hoverinfo="skip",
                marker=dict(color=colors[symbol], size=8,
                            line=dict(color=tokens["surface"], width=2)),
            )
        )
        fig.add_annotation(
            x=ts, y=y, text=f"<b>{symbol}</b> {value:+.2f}%", showarrow=False,
            xanchor="left", xshift=10, font=dict(color=tokens["ink"], size=12),
        )

    fig.add_hline(y=0, line=dict(color=tokens["axis"], width=1))
    layout = _layout(tokens, 320, uirevision)
    layout["margin"]["r"] = 120
    fig.update_layout(**layout)
    fig.update_xaxes(**_axis(tokens, title_text="Time (UTC)"))
    fig.update_yaxes(**_axis(tokens, ticksuffix="%", tickformat="+.2f"))
    return fig


PLOTLY_CONFIG = {"displayModeBar": False}


# --- Page sections ---
def render_header(latest: pd.Timestamp | None, live_updates: bool) -> None:
    left, right = st.columns([3, 2], vertical_alignment="center")
    with left:
        st.title("Real-time stock analytics", anchor=False)
        st.caption("Kafka → stream consumer → SQLite · Z-score anomaly detection")

    with right, st.container(horizontal=True, horizontal_alignment="right"):
        if latest is None:
            st.badge("No data", icon=":material/hourglass_empty:", color="gray")
            return
        now = pd.Timestamp.now(tz="UTC").tz_localize(None)
        age = (now - latest).total_seconds()
        if not live_updates:
            # Status would freeze while paused, so don't claim "Live".
            st.badge("Paused", icon=":material/pause:", color="gray")
        elif age <= LIVE_MAX_AGE_S:
            st.badge("Live", icon=":material/sensors:", color="green")
        elif age <= 120:
            st.badge(f"Delayed · {humanize_seconds(age)}", icon=":material/schedule:", color="orange")
        else:
            st.badge(f"Offline · last tick {humanize_seconds(age)} ago",
                     icon=":material/sensors_off:", color="red")
        st.caption(f"Last tick {latest:%H:%M:%S} UTC", width="content")


def render_empty_state(error: Exception | None) -> None:
    with st.container(border=True):
        st.subheader("Waiting for ticks", anchor=False)
        st.write(
            "The dashboard reads from the consumer's SQLite database. "
            "Start the pipeline from the project root:"
        )
        st.code(
            "python src/consumer/stock_consumer.py   # terminal 1\n"
            "python src/producer/stock_producer.py   # terminal 2",
            language="bash",
        )
        st.caption(f"Database: `{DB_PATH}`")
        if error is not None:
            st.caption(f"Details: {error}")


def render_price_cards(df: pd.DataFrame, window_label: str) -> None:
    cols = st.columns(len(STOCKS))
    for col, symbol in zip(cols, STOCKS):
        s = df[df["symbol"] == symbol]
        with col, st.container(border=True):
            if s.empty:
                st.metric(symbol, "—")
                st.caption("No ticks in window")
                continue
            first, last = s["price"].iloc[0], s["price"].iloc[-1]
            # Offset by the window low: a $0-based area would flatten the line.
            rel = (s["price"] - s["price"].min()).round(4)
            step = max(1, len(rel) // 60)
            spark = rel.iloc[::step].tolist()
            if len(rel) > 1 and (len(rel) - 1) % step:
                spark.append(rel.iloc[-1])
            st.metric(
                symbol,
                f"${last:,.2f}",
                f"{(last / first - 1) * 100:+.2f}%",
                delta_description=f"over {window_label}",
                chart_data=spark,
                chart_type="area",
            )
            n = int(s["is_anomaly"].sum())
            if n:
                st.badge(plural(n, "anomaly", "anomalies"),
                         icon=":material/warning:", color="red")
            else:
                st.badge("No anomalies", icon=":material/check_circle:", color="gray")


def render_detail(df: pd.DataFrame, tokens: dict, window_label: str) -> None:
    with st.container(border=True):
        top_l, top_r = st.columns([2, 3], vertical_alignment="center")
        with top_l:
            st.subheader("Price & Z-score", anchor=False)
        with top_r:
            symbol = st.segmented_control(
                "Symbol", STOCKS, default=STOCKS[0], required=True,
                key="symbol", label_visibility="collapsed", width="stretch",
            )

        sdf = df[df["symbol"] == symbol]
        if sdf.empty:
            st.info(f"No {symbol} ticks in the last {window_label}.")
            return

        st.plotly_chart(
            detail_chart(sdf, symbol, tokens, uirevision=f"{symbol}-{window_label}"),
            config=PLOTLY_CONFIG, theme=None, key="detail_chart",
        )
        st.caption(
            f"Shaded band: where each tick was expected to land, given the mean ± {Z_THRESHOLD:g}σ "
            f"of the previous {Z_WINDOW} returns. A tick outside it is flagged. "
            "Rings mark injected jumps: ring with a red dot = caught, ring alone = missed, "
            "red dot alone = false alarm. Drag to zoom, double-click to reset."
        )
        with st.expander(f"{symbol} ticks as a table"):
            table = sdf.sort_values("timestamp", ascending=False).head(200)
            st.dataframe(
                table[["timestamp", "price", "band_low", "band_high", "change_pct", "z_score",
                       "is_anomaly", "is_injected"]],
                hide_index=True,
                height=280,
                column_config={
                    "timestamp": st.column_config.DatetimeColumn("Time (UTC)", format="HH:mm:ss.SSS"),
                    "price": st.column_config.NumberColumn("Price", format="$%.2f"),
                    "band_low": st.column_config.NumberColumn("Expected low", format="$%.2f"),
                    "band_high": st.column_config.NumberColumn("Expected high", format="$%.2f"),
                    "change_pct": st.column_config.NumberColumn("Tick change", format="%+.4f%%"),
                    "z_score": st.column_config.NumberColumn("|Z|", format="%.2f"),
                    "is_anomaly": st.column_config.CheckboxColumn("Anomaly"),
                    "is_injected": st.column_config.CheckboxColumn("Injected"),
                },
            )


def render_pipeline_stats(df: pd.DataFrame, latest: pd.Timestamp) -> None:
    recent = df[df["timestamp"] > latest - pd.Timedelta(seconds=THROUGHPUT_SPAN_S)]
    throughput = len(recent) / THROUGHPUT_SPAN_S
    n_anom = int(df["is_anomaly"].sum())
    rate = n_anom / len(df) * 100 if len(df) else 0.0
    peak = df.loc[df["z_score"].idxmax()] if len(df) else None

    with st.container(border=True):
        st.subheader("Pipeline", anchor=False)
        a, b = st.columns(2)
        a.metric("Throughput", f"{throughput:.1f}/s", help=f"Ticks per second over the last {THROUGHPUT_SPAN_S} s of data")
        b.metric("Ticks in window", f"{len(df):,}")
        c, d = st.columns(2)
        c.metric("Anomaly rate", f"{rate:.1f}%", help=f"{n_anom:,} of {len(df):,} ticks flagged")
        if peak is not None:
            d.metric("Peak |Z|", f"{peak['z_score']:.2f}", help=f"{peak['symbol']} at {peak['timestamp']:%H:%M:%S} UTC")
        else:
            d.metric("Peak |Z|", "—")

        # Only ticks the detector could score; jumps during its warm-up don't count as misses.
        scored = df["band_low"].notna()
        flagged = (df["is_anomaly"] == 1) & scored
        injected = (df["is_injected"] == 1) & scored
        tp = int((flagged & injected).sum())
        n_flagged, n_injected = int(flagged.sum()), int(injected.sum())
        e, f = st.columns(2)
        if n_injected:
            precision = f"{tp / n_flagged:.0%}" if n_flagged else "—"
            e.metric("Precision", precision,
                     help=f"Flags that were injected jumps: {tp} of {n_flagged}")
            f.metric("Recall", f"{tp / n_injected:.0%}",
                     help=f"Injected jumps that were flagged: {tp} of {n_injected}")
        else:
            no_truth = ("No injected jumps in this window, so there is nothing to score against. "
                        "The producer injects them when INJECT_RATE > 0.")
            e.metric("Precision", "—", help=no_truth)
            f.metric("Recall", "—", help=no_truth)


def render_anomaly_feed(df: pd.DataFrame, window_label: str) -> None:
    feed = df[df["is_anomaly"] == 1].sort_values("timestamp", ascending=False).head(100).copy()
    # Round first and add 0.0 so a tiny negative move shows as +0.00%, not -0.00%.
    feed["change_pct"] = feed["change_pct"].round(2) + 0.0
    with st.container(border=True):
        st.subheader("Anomaly feed", anchor=False)
        if feed.empty:
            st.caption(f"No anomalies in the last {window_label}.")
            return
        st.dataframe(
            feed[["timestamp", "symbol", "change_pct", "z_score", "is_injected"]],
            hide_index=True,
            height=316,
            column_config={
                "timestamp": st.column_config.DatetimeColumn("Time", format="HH:mm:ss", width="small"),
                "symbol": st.column_config.TextColumn("Symbol", width="small"),
                "change_pct": st.column_config.NumberColumn("Move", format="%+.2f%%", width="small"),
                "z_score": st.column_config.NumberColumn("|Z|", format="%.2f", width="small"),
                "is_injected": st.column_config.CheckboxColumn(
                    "Injected", width="small",
                    help="Ticked when the producer injected a jump here: a true positive",
                ),
            },
        )


def render_overview(df: pd.DataFrame, tokens: dict, window_label: str) -> None:
    with st.container(border=True):
        st.subheader("Market overview", anchor=False)
        st.caption(f"% change since the start of the {window_label} window — "
                   "comparable across very different share prices.")
        st.plotly_chart(
            overview_chart(df, tokens, uirevision=window_label),
            config=PLOTLY_CONFIG, theme=None, key="overview_chart",
        )


def render_dashboard(window_label: str, live_updates: bool) -> None:
    tokens = theme_tokens()
    try:
        df, latest = load_window(WINDOWS[window_label])
        error = None
    except (sqlite3.Error, pd.errors.DatabaseError) as exc:
        df, latest, error = pd.DataFrame(), None, exc

    render_header(latest, live_updates)

    if df.empty or latest is None:
        render_empty_state(error)
        return

    render_price_cards(df, window_label)

    main, side = st.columns([5, 3])
    with main:
        render_detail(df, tokens, window_label)
    with side:
        render_pipeline_stats(df, latest)
        render_anomaly_feed(df, window_label)

    render_overview(df, tokens, window_label)


# --- Sidebar controls (outside the fragment; changing them reruns the page) ---
with st.sidebar:
    st.header("Controls", anchor=False)
    window_label = st.segmented_control(
        "History window", list(WINDOWS), default="5 min", required=True, key="window",
        format_func=lambda label: label.replace(" min", "m").replace(" hour", "h"),
        width="stretch",
    )
    refresh_s = st.select_slider(
        "Refresh every", REFRESH_OPTIONS, value=2, format_func=lambda s: f"{s} s", key="refresh"
    )
    live_updates = st.toggle("Live updates", value=True, key="live")

    st.divider()
    st.subheader("Detector", anchor=False)
    st.markdown(
        f"Each tick's return is scored against the previous **{Z_WINDOW} returns** of its "
        f"symbol and flagged when **|Z| > {Z_THRESHOLD:g}**."
    )
    # Two lines: one formula is wider than the sidebar.
    st.latex(r"r_t = \ln\frac{p_t}{p_{t-1}}")
    st.latex(r"Z = \frac{r_t - \mu_{%d}}{\sigma_{%d}}" % (Z_WINDOW, Z_WINDOW))

    st.divider()
    st.caption(f"Topic `stock-ticks` · database `{DB_PATH.name}`")


# --- Live region: only this part reruns on each refresh ---
st.fragment(render_dashboard, run_every=refresh_s if live_updates else None)(
    window_label, live_updates
)
