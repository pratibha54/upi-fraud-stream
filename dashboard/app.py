"""Live fraud dashboard over the Postgres tables.

    docker compose --profile dashboard up -d        then open http://localhost:8501
"""
from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st

from dashboard import queries as Q
from streaming.profiles import connect

IST = ZoneInfo("Asia/Kolkata")
BLUE = "#257de0"
GREY = "#808080"      # readable on Streamlit's light and dark backgrounds
PERIODS = {"Last 15 minutes": 15, "Last hour": 60, "Last 24 hours": 24 * 60,
           "All time": 60 * 24 * 365}
RULE_NAMES = {"VELOCITY": "Velocity", "AMOUNT_SPIKE": "Amount spike",
              "IMPOSSIBLE_TRAVEL": "Impossible travel", "ML_ANOMALY": "ML model"}
SEVERITY = {"HIGH": "🔴 High", "MEDIUM": "🟠 Medium", "LOW": "🟡 Low"}
CAUGHT_AS = {"VELOCITY": "bursts", "AMOUNT_SPIKE": "spikes", "IMPOSSIBLE_TRAVEL": "far-away payments",
             "ML_ANOMALY": "cases of any kind"}


def pct(x) -> str:
    return "–" if x is None else f"{100 * x:.1f}%"


def secs(x) -> str:
    return "–" if x is None else f"{x:.1f} s"


def of(part, whole, noun) -> str:
    return f"{part} of {whole} {noun}" if whole else f"no {noun} yet"


def load(minutes: int) -> dict:
    conn = connect()
    try:
        with conn.cursor() as cur:
            return {"tps": Q.tps_series(cur), "feed": Q.alert_feed(cur),
                    "by_rule": Q.alerts_by_rule(cur, minutes),
                    "by_city": Q.alerts_by_city(cur, minutes),
                    "quality": Q.quality(cur, minutes), "age": Q.last_payment_age(cur)}
    finally:
        conn.close()


def bars(data: list[dict], cat: str) -> alt.LayerChart:
    df = pd.DataFrame(data)
    top = max(int(df["alerts"].max()), 1)
    base = alt.Chart(df).encode(
        y=alt.Y(f"{cat}:N", sort=None, title=None,
                axis=alt.Axis(ticks=False, domain=False, labelLimit=160)),
        x=alt.X("alerts:Q", axis=None, scale=alt.Scale(domain=[0, top * 1.12])),
        tooltip=[alt.Tooltip(f"{cat}:N", title=cat.capitalize()),
                 alt.Tooltip("alerts:Q", title="Alerts")])
    return (base.mark_bar(color=BLUE, size=14, cornerRadiusEnd=4)
            + base.mark_text(align="left", dx=5, color=GREY).encode(text="alerts:Q")
            ).properties(height=28 * len(df) + 10)


def tps_chart(data: list[dict]) -> alt.LayerChart:
    base = alt.Chart(pd.DataFrame(data)).encode(
        x=alt.X("time:T", title=None, axis=alt.Axis(format="%H:%M", grid=False, tickCount=6)),
        y=alt.Y("tps:Q", title=None, axis=alt.Axis(tickCount=4), scale=alt.Scale(zero=True)))
    hover = alt.selection_point(on="pointerover", nearest=True, empty=False, encodings=["x"])
    tip = [alt.Tooltip("time:T", title="Time (IST)", format="%H:%M:%S"),
           alt.Tooltip("tps:Q", title="Per second", format=".1f")]
    return (base.mark_line(color=BLUE, strokeWidth=2, strokeCap="round", strokeJoin="round")
            + base.mark_rule(color=GREY).encode(
                opacity=alt.condition(hover, alt.value(0.5), alt.value(0)), tooltip=tip)
            .add_params(hover)
            + base.mark_point(color=BLUE, filled=True, size=70).encode(
                opacity=alt.condition(hover, alt.value(1), alt.value(0)))
            ).properties(height=230)


def status(age) -> None:
    if age is None:
        st.info("No payments yet. Start the generator and the detector.")
    elif age > 30:
        ago = f"{age:.0f} seconds" if age < 120 else f"{age / 60:.0f} minutes" \
            if age < 7200 else f"{age / 3600:.0f} hours"
        st.warning(f"No new payments for {ago}. Check that the generator and the detector are running.")


def quality_panel(q: dict) -> None:
    o = q["overall"]
    st.subheader("How good are the alerts?")
    st.caption("These four numbers cover the three rules. The ML model has its own row in the table.")
    c = st.columns(4)
    c[0].metric("Precision", pct(o["precision"]),
                help="Of everything flagged, how much was really planted fraud?")
    c[0].caption(of(o["true_alerts"], o["alerts"], "alerts were fraud"))
    c[1].metric("Recall", pct(o["recall"]),
                help="Of all the planted fraud, how much was caught by the rule meant for it? "
                     "One burst of payments counts as one case.")
    c[1].caption(of(o["caught"], o["cases"], "fraud cases caught"))
    c[2].metric("Average latency", secs(o["avg_s"]), help="From payment created to alert raised.")
    c[2].caption("payment made → alert raised")
    c[3].metric("95th percentile latency", secs(o["p95_s"]),
                help="95% of alerts were raised within this time.")
    c[3].caption("95% of alerts are faster")
    st.dataframe(pd.DataFrame([{
        "Rule": RULE_NAMES[r["rule"]], "Alerts": r["alerts"], "Really fraud": r["true_alerts"],
        "Precision": pct(r["precision"]),
        "Planted fraud": f"{r['cases']} {CAUGHT_AS[r['rule']]}", "Caught": r["caught"],
        "Recall": pct(r["recall"]), "Average latency": secs(r["avg_s"]),
        "95th percentile": secs(r["p95_s"])} for r in q["rules"]]),
        hide_index=True, use_container_width=True)


def feed_table(feed: list[dict]) -> None:
    if not feed:
        st.caption("No alerts yet.")
        return
    df = pd.DataFrame(feed)
    df["severity"] = df["severity"].map(SEVERITY)
    df["rule"] = df["rule"].map(RULE_NAMES)
    st.dataframe(
        df[["raised", "severity", "rule", "user_id", "city", "amount", "why", "latency_s"]],
        hide_index=True, use_container_width=True, height=390,
        column_config={
            "raised": "Raised (IST)", "severity": "Severity", "rule": "Rule", "user_id": "User",
            "city": "City", "why": st.column_config.TextColumn("Why", width="large"),
            "amount": st.column_config.NumberColumn("Amount", format="₹%d"),
            "latency_s": st.column_config.NumberColumn("Latency", format="%.1f s")})


def main() -> None:
    st.set_page_config(page_title="UPI fraud monitor", page_icon="🛡️", layout="wide")
    head, period_col, every_col = st.columns([4, 1, 1], vertical_alignment="bottom")
    head.title("UPI fraud monitor")
    minutes = PERIODS[period_col.selectbox("Period", list(PERIODS), index=1)]
    every = every_col.selectbox("Refresh every", [2, 5, 10, 30], index=1,
                                format_func=lambda s: f"{s} seconds")

    @st.fragment(run_every=every)
    def live() -> None:
        try:
            d = load(minutes)
        except psycopg2.Error as exc:       # keep refreshing: it recovers when Postgres is back
            st.error(f"Cannot read from Postgres. Retrying every {every} seconds.")
            st.caption(str(exc).strip())
            return
        status(d["age"])

        left, right = st.columns([3, 2], gap="large")
        with left:
            st.subheader("Transactions per second")
            recent = d["tps"][-6:]
            st.metric("Average over the last minute", f"{sum(r['tps'] for r in recent) / len(recent):.1f}")
            st.altair_chart(tps_chart(d["tps"]), use_container_width=True)
        with right:
            st.subheader("Alerts by rule")
            st.altair_chart(bars([{**r, "rule": RULE_NAMES[r["rule"]]} for r in d["by_rule"]], "rule"),
                            use_container_width=True)
            st.subheader("Alerts by city")
            if d["by_city"]:
                with st.container(height=230, border=False):
                    st.altair_chart(bars(d["by_city"], "city"), use_container_width=True)
            else:
                st.caption("No alerts in this period.")

        quality_panel(d["quality"])
        st.subheader("Latest alerts")
        feed_table(d["feed"])
        st.caption(f"Updated {datetime.now(IST):%H:%M:%S} IST. The period applies "
                   "to everything except the transactions chart (last 10 minutes) and the latest alerts.")

    live()


if __name__ == "__main__":
    main()
