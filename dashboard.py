"""Inspect station measurements and replay health."""

import json

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from study import HERE, load


st.set_page_config(page_title="Irrigation sensor observatory", layout="wide")
st.title("Irrigation sensor observatory")
st.caption("USDA SCAN · Hourly observations from May 2024")
labels = {"2049": "Powder Mill · Maryland", "2036": "Rock Springs · Pennsylvania"}
station = st.selectbox("Station", list(labels), format_func=labels.get)
sensor = load()
selected = sensor[sensor.station == station].set_index("station_time")
recent = selected.iloc[-1]
areas = st.columns(3)
areas[0].metric("Latest moisture at 4 inches", f"{recent.moisture_pct:.1f}%")
areas[1].metric("Latest air temperature", f"{recent.temp_c:.1f} °C")
areas[2].metric("Reported precipitation for May", f"{selected.rain_mm.sum():.1f} mm")
st.subheader("Hourly moisture")
series = go.Figure(go.Scatter(
    x=selected.index, y=selected.moisture_pct, mode="lines", line=dict(color="#17694e"),
))
series.update_layout(height=350, xaxis_title="Station report time", yaxis_title="Volumetric moisture (%)")
st.plotly_chart(series, key="station-moisture")
st.subheader("Three-hour forecast error")
path = HERE / "reports" / "metrics.json"
if path.is_file():
    metrics = json.loads(path.read_text(encoding="utf-8"))
    values = [value for value in metrics["test_scores"] if value["station"] == station]
    comparison = go.Figure(go.Bar(
        x=[value["model"] for value in values], y=[value["mae"] for value in values], marker_color="#17694e",
    ))
    comparison.update_layout(height=325, yaxis_title="MAE (percentage points)")
    st.plotly_chart(comparison, key="forecast-error")
    st.write(f"Validation selected {metrics['selected_model']}. High residuals flag departures from its expected behavior.")
else:
    st.info("Run study.py to calculate forecast and residual results.")
st.subheader("Kafka, Spark and PostgreSQL replay")
path = HERE / "reports" / "replay-verification.json"
if not path.exists():
    st.info("Run replay.ps1 to measure delivery counts and replay latency.")
else:
    replay = json.loads(path.read_text(encoding="utf-8-sig"))
    st.dataframe(pd.DataFrame([
        {"phase": label, **replay[label]} for label in ("first", "second")
    ]))
st.caption("Historical sensor measurements. Converting a point moisture change to layer storage requires a depth assumption.")
