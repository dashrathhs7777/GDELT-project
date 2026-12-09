"""Civilization Pulse dashboard (presentation layer; the analysis lives in the pipelines).

Run: streamlit run dashboard/app.py
Reads data/processed/country_day.parquet (local fallback now; Spark/Cassandra later).
"""
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data" / "processed" / "country_day.parquet"
BENCH = ROOT / "docs" / "results" / "benchmarks.md"
MANIFEST = ROOT / "data" / "raw" / "manifest.csv"

# GDELT uses FIPS 10-4 country codes (not ISO). Partial name map; unknown codes show as-is.
NAMES = {"US": "United States", "UK": "United Kingdom", "IN": "India", "PK": "Pakistan",
         "CH": "China", "RS": "Russia", "IS": "Israel", "GZ": "Gaza Strip", "UP": "Ukraine",
         "IR": "Iran", "SA": "Saudi Arabia", "FR": "France", "GM": "Germany", "JA": "Japan",
         "BG": "Bangladesh", "NP": "Nepal", "CE": "Sri Lanka", "AF": "Afghanistan",
         "BM": "Myanmar", "TH": "Thailand", "AS": "Australia", "CA": "Canada", "BR": "Brazil",
         "MX": "Mexico", "NI": "Nigeria", "SF": "South Africa", "EG": "Egypt", "TU": "Turkey",
         "SY": "Syria", "IZ": "Iraq", "LE": "Lebanon", "YM": "Yemen", "KN": "North Korea",
         "KS": "South Korea", "TW": "Taiwan", "SU": "Sudan", "ET": "Ethiopia", "SO": "Somalia"}
GROUPS = ["protest", "conflict", "cooperation"]
COLORS = {"protest": "#e8a33d", "conflict": "#d1495b", "cooperation": "#2e86ab", "other": "#9aa5b1"}

st.set_page_config(page_title="Civilization Pulse", page_icon="🌍", layout="wide")


def label(code: str) -> str:
    return f"{NAMES[code]} ({code})" if code in NAMES else code


@st.cache_data
def load(mtime: float) -> pd.DataFrame:  # mtime in the key -> cache refreshes when the file changes
    return pd.read_parquet(DATA)


def regroup(df: pd.DataFrame, gran: str) -> pd.DataFrame:
    """Re-aggregate country-day rows to day or month; shares/means recomputed from sums."""
    d = df.copy()
    d["period"] = d["date"].dt.to_period("M").dt.to_timestamp() if gran == "Month" else d["date"]
    num = ["protest", "conflict", "cooperation", "other", "total_events",
           "sum_goldstein", "sum_tone", "sum_articles"]
    g = d.groupby(["country", "period"], as_index=False)[num].sum()
    for k in GROUPS:
        g[f"{k}_share"] = g[k] / g["total_events"]
    g["avg_tone"] = g["sum_tone"] / g["total_events"]
    g["avg_goldstein"] = g["sum_goldstein"] / g["total_events"]
    return g


st.title("🌍 Civilization Pulse")
st.caption("Reported protest, conflict and cooperation in the GDELT event archive. "
           "Shows what news *reported*, not ground truth; shares are normalised by total event volume.")

if not DATA.exists():
    st.warning("No processed data yet. Run `python scripts/pilot_download.py` then "
               "`python scripts/local_aggregate.py` (or the Spark pipeline).")
    st.stop()

raw = load(DATA.stat().st_mtime)
with st.sidebar:
    st.header("Controls")
    gran = st.radio("Time granularity", ["Day", "Month"], horizontal=True)
    min_events = st.slider("Min events per country (filters noise)", 0, 5000, 200, 50)
    mode = st.radio("Measure", ["Share of events (normalised)", "Raw counts"])
    st.divider()
    st.caption(f"Data: {raw['date'].min():%Y-%m-%d} to {raw['date'].max():%Y-%m-%d}")

per = regroup(raw, gran)
totals = per.groupby("country")["total_events"].sum()
eligible = sorted(totals[totals >= min_events].index, key=lambda c: -totals[c])
suffix = "_share" if mode.startswith("Share") else ""
ycols = [f"{k}{suffix}" for k in GROUPS]

tab_over, tab_country, tab_compare, tab_pipe = st.tabs(
    ["Overview", "Country explorer", "Compare countries", "Pipeline & data"])

with tab_over:
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Events processed", f"{int(raw['total_events'].sum()):,}")
    c2.metric("Countries", f"{raw['country'].nunique():,}")
    c3.metric("Days", f"{raw['date'].nunique():,}")
    c4.metric("Protest share (global)", f"{raw['protest'].sum() / raw['total_events'].sum():.1%}")

    glob = per.groupby("period", as_index=False)[GROUPS + ["total_events"]].sum()
    if mode.startswith("Share"):
        for k in GROUPS:
            glob[k] = glob[k] / glob["total_events"]
    fig = px.area(glob, x="period", y=GROUPS, color_discrete_map=COLORS,
                  title="Global event mix over time", labels={"value": "share" if suffix else "events"})
    st.plotly_chart(fig, use_container_width=True)

    st.subheader("Where is each type most prominent?")
    kind = st.selectbox("Event group", GROUPS)
    rank = (per[per["country"].isin(eligible)].groupby("country")[[kind, "total_events"]].sum()
            .assign(share=lambda x: x[kind] / x["total_events"]).sort_values("share", ascending=False)
            .head(20).reset_index())
    rank["name"] = rank["country"].map(label)
    st.plotly_chart(px.bar(rank, x="share", y="name", orientation="h", color_discrete_sequence=[COLORS[kind]],
                           title=f"Top countries by {kind} share (min {min_events} events)")
                    .update_layout(yaxis={"categoryorder": "total ascending"}), use_container_width=True)

with tab_country:
    if not eligible:
        st.info("No countries meet the minimum-events filter.")
    else:
        code = st.selectbox("Country", eligible, format_func=label)
        d = per[per["country"] == code].sort_values("period")
        st.plotly_chart(px.line(d, x="period", y=ycols, markers=True,
                                color_discrete_sequence=[COLORS[k] for k in GROUPS],
                                title=f"{label(code)}: event mix"), use_container_width=True)
        a, b = st.columns(2)
        a.plotly_chart(px.line(d, x="period", y="avg_tone", markers=True, title="Average tone (negative = more negative coverage)"),
                       use_container_width=True)
        b.plotly_chart(px.bar(d, x="period", y="total_events", title="News/event volume (coverage confound)"),
                       use_container_width=True)
        st.caption("Compare share changes against total volume: a spike in raw counts with flat shares is usually just more coverage.")

with tab_compare:
    picks = st.multiselect("Countries", eligible, default=eligible[:4], format_func=label)
    metric = st.selectbox("Metric", ycols + ["avg_tone", "avg_goldstein", "total_events"])
    if picks:
        d = per[per["country"].isin(picks)].copy()
        d["name"] = d["country"].map(label)
        st.plotly_chart(px.line(d, x="period", y=metric, color="name", markers=True), use_container_width=True)
        heat = d.groupby("name")[ycols].mean().round(4)
        st.dataframe(heat.style.format("{:.3f}" if suffix else "{:,.0f}"), use_container_width=True)

with tab_pipe:
    st.subheader("Pipeline status")
    st.markdown("`raw GDELT zips → (HDFS) → MapReduce / Spark → Parquet → Hive → Cassandra → this dashboard`")
    st.info("Currently fed by the local pandas fallback. HDFS, Spark, Hive, Kafka and Cassandra stages are being added; "
            "see `docs/project/history/TASKS.md`.")
    if MANIFEST.exists():
        m = pd.read_csv(MANIFEST)
        st.write(f"**Raw files:** {len(m)}  |  **Compressed:** {m['bytes'].sum() / 1e6:.1f} MB")
        st.dataframe(m, use_container_width=True)
    if BENCH.exists():
        st.markdown(BENCH.read_text(encoding="utf-8"))
    with st.expander("Data limitations"):
        st.markdown("- GDELT counts *reported* events; coverage, translation and coding errors apply.\n"
                    "- Country = ActionGeo FIPS code, not ISO.\n"
                    "- Late-reported events (event date more than 7 days before the date added) are dropped; "
                    "in the 3-day pilot this removed about 1.7% of events (290,223 to 285,169).\n"
                    "- Trends need weeks/months of data; the 3-day pilot only demonstrates the interface.")
