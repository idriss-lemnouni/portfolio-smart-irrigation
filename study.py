"""Model moisture updates from hourly USDA SCAN records and prepare replay events."""

import argparse
import hashlib
import io
import json
from pathlib import Path
from urllib.request import urlopen

import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from threadpoolctl import threadpool_limits

HERE = Path(__file__).resolve().parent
HORIZON = 3
TRAIN_END = pd.Timestamp("2024-05-21")
TEST_START = pd.Timestamp("2024-05-25")


def load():
    data = HERE / "data"
    records = json.loads((data / "source-manifest.json").read_text(encoding="utf-8"))
    observations = []
    for record in records:
        station = record["triplet"].split(":")[0]
        path = data / "raw" / f"scan-{station}.csv"
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            with urlopen(record["url"], timeout=45) as response:
                payload = response.read(1_000_001)
            if hashlib.sha256(payload).hexdigest() != record["sha256"]:
                raise ValueError(f"Unexpected source for {station}.")
            part = path.with_suffix(".part")
            part.write_bytes(payload)
            part.replace(path)
        payload = path.read_bytes()
        if hashlib.sha256(payload).hexdigest() != record["sha256"]:
            raise ValueError(f"Checksum mismatch for {station}.")
        frame = pd.read_csv(io.BytesIO(payload), comment="#").rename(columns={
            "Date": "station_time", "Station Id": "station", "Soil Moisture Percent -4in (pct)": "moisture_pct",
            "Air Temperature Observed (degF)": "temp_f", "Relative Humidity (pct)": "rh_pct",
            "Precipitation Increment (in)": "rain_inches",
        })
        frame["station"] = frame.station.astype(str)
        frame["station_time"] = pd.to_datetime(frame.station_time, format="%Y-%m-%d %H:%M")
        frame["temp_c"] = (frame.temp_f - 32) * (5 / 9)
        frame["rain_mm"] = frame.rain_inches * 25.4
        keep = ["station", "station_time", "moisture_pct", "temp_c", "rh_pct", "rain_mm"]
        frame = frame[keep].sort_values("station_time")
        if (len(frame) != record["rows"] or set(frame.station) != {station}
                or not frame.station_time.diff().iloc[1:].eq(pd.Timedelta(hours=1)).all()
                or not frame.moisture_pct.between(0, 100).all() or not frame.rh_pct.between(0, 100).all()
                or not frame.rain_mm.ge(0).all() or not np.isfinite(frame.temp_c).all()):
            raise ValueError(f"Invalid hourly source for {station}.")
        observations.append(frame)
    return pd.concat(observations, ignore_index=True)


def make_features(rows):
    series = rows.sort_values(["station", "station_time"]).copy()
    grouped = series.groupby("station")
    for lag in (1, 3, 6, 24):
        series[f"moisture_lag_{lag}"] = grouped.moisture_pct.shift(lag)
    series["recent_rain_mm"] = grouped.rain_mm.transform(lambda rain: rain.rolling(6).sum())
    hours = series.station_time.dt.hour
    series["hour_sin"] = np.sin(hours * np.pi / 12)
    series["hour_cos"] = np.cos(hours * np.pi / 12)
    series["target"] = grouped.moisture_pct.shift(-HORIZON)
    series["target_time"] = grouped.station_time.shift(-HORIZON)
    series["station_2036"] = series.station.eq("2036").astype(int)
    fields = ["moisture_pct", "temp_c", "rh_pct", "recent_rain_mm", "hour_sin", "hour_cos", "station_2036"]
    fields.extend(f"moisture_lag_{lag}" for lag in (1, 3, 6, 24))
    return series.dropna(subset=[*fields, "target", "target_time"]), fields


def split_rolling(series):
    train = series[series.target_time < TRAIN_END]
    validation = series[(series.station_time >= TRAIN_END) & (series.target_time < TEST_START)]
    test = series[series.station_time >= TEST_START]
    return train, validation, test


def prepare(path):
    rows = load().sort_values(["station_time", "station"])
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as output:
        for row in rows.itertuples(index=False):
            time = row.station_time.isoformat()
            key = hashlib.sha256(f"{row.station}|{time}".encode()).hexdigest()
            event = {
                "event_id": key, "station": row.station, "station_time": time,
                "moisture_pct": row.moisture_pct, "temp_c": round(row.temp_c, 6),
                "rh_pct": row.rh_pct, "rain_mm": round(row.rain_mm, 6),
            }
            output.write(key + "\t" + json.dumps(event, allow_nan=False, separators=(",", ":")) + "\n")


def draw(raw, test, report):
    folder = HERE / "reports" / "figures"
    folder.mkdir(parents=True, exist_ok=True)
    colors = {"2049": "#166a56", "2036": "#3565a8"}

    def save(fig, key):
        fig.text(.02, .015, "Source: USDA NRCS Soil Climate Analysis Network · May 2024", fontsize=8)
        fig.tight_layout(rect=(0, .045, 1, .97))
        fig.savefig(folder / f"{key}.png", dpi=165, facecolor="#f9fbf9")
        plt.close(fig)

    fig, axes = plt.subplots(2, 1, sharex=True, figsize=(10.4, 6.7))
    for station, subset in raw.groupby("station"):
        axes[0].plot(subset.station_time, subset.moisture_pct, color=colors[station], label=station, linewidth=1)
        axes[1].plot(subset.station_time, subset.temp_c, color=colors[station], label=station, linewidth=1)
    axes[0].set(title="Volumetric soil moisture at 4 inches", ylabel="Moisture (%)")
    axes[1].set(title="Observed air temperature", ylabel="Temperature (°C)", xlabel="Station report time")
    axes[0].legend(title="Station")
    save(fig, "station-series")

    fig, ax = plt.subplots(figsize=(9, 4.8))
    scores = pd.DataFrame(report["test_scores"]).pivot(index="model", columns="station", values="mae")
    scores.plot.barh(ax=ax, color=[colors[name] for name in scores.columns])
    ax.set(title="Three-hour-ahead soil-moisture forecast", xlabel="Mean absolute error (percentage points)")
    save(fig, "forecast-errors")

    fig, axes = plt.subplots(2, 1, sharex=True, figsize=(9.5, 6.6))
    for ax, (station, series) in zip(axes, test.groupby("station"), strict=True):
        ax.plot(series.target_time, series.target, color="#273637", label="Observed")
        ax.plot(series.target_time, series.prediction, color=colors[station], label=report["selected_model"])
        ax.set(title=f"Station {station}", ylabel="Moisture (%)")
        ax.legend()
    axes[1].set_xlabel("Forecasted station hour")
    save(fig, "holdout-forecast")

    fig, ax = plt.subplots(figsize=(9.2, 4.9))
    for station, series in test.groupby("station"):
        ax.scatter(series.target_time, series.abs_error, s=9, alpha=.6, c=colors[station], label=station)
        flagged = series[series.flag]
        ax.scatter(flagged.target_time, flagged.abs_error, s=35, marker="x", color=colors[station])
    ax.set(title="Forecast residuals and calibration-based flags", ylabel="Absolute residual (percentage points)")
    ax.legend(title="Station")
    save(fig, "residual-flags")

    fig, axes = plt.subplots(2, 1, sharex=True, figsize=(9.8, 6.8))
    for ax, (station, series) in zip(axes, raw.groupby("station"), strict=True):
        daily = series.set_index("station_time").resample("D").agg({"moisture_pct": "last", "rain_mm": "sum"})
        # A one-percentage-point shift corresponds to 1 mm in an assumed 100 mm layer.
        centered = daily.moisture_pct.diff()
        ax.bar(daily.index, centered, color=colors[station], width=.7, alpha=.8, label="Indicative storage change")
        ax.plot(daily.index, daily.rain_mm, "o-", color="#b4572e", linewidth=1, label="Precipitation")
        ax.set(title=f"Station {station}", ylabel="Water equivalent (mm)")
        ax.legend(fontsize=8)
    axes[1].set_xlabel("Station date")
    save(fig, "storage-and-rain")

    fig, ax = plt.subplots(figsize=(8.5, 4.8))
    for station, series in raw.groupby("station"):
        hourly = series.groupby(series.station_time.dt.hour).temp_c.median()
        ax.plot(hourly.index, hourly, "o-", color=colors[station], label=station)
    ax.set(title="Diurnal temperature profiles by station", xlabel="Hour in station report", ylabel="Median temperature (°C)")
    ax.legend()
    save(fig, "diurnal-temperature")


def run():
    raw = load()
    series, fields = make_features(raw)
    train, validation, test = split_rolling(series)
    estimators = {
        "Persistence": None, "Ridge": make_pipeline(StandardScaler(), Ridge(alpha=4)),
        "Boosting": HistGradientBoostingRegressor(max_iter=100, max_leaf_nodes=12, random_state=365, l2_regularization=2),
    }
    val, heldout = validation.copy(), test.copy()
    summary = []
    for name, model in estimators.items():
        if model is not None:
            model.fit(train[fields], train.target)
        val[name] = model.predict(val[fields]) if model is not None else val.moisture_pct
        heldout[name] = model.predict(heldout[fields]) if model is not None else heldout.moisture_pct
        for station, frame in heldout.groupby("station"):
            summary.append({"station": station, "model": name, "n": len(frame),
                            "mae": float((frame[name] - frame.target).abs().mean())})
    selected = min(estimators, key=lambda name: (val[name] - val.target).abs().mean())
    val["abs_error"] = (val[selected] - val.target).abs()
    threshold = val.groupby("station").abs_error.quantile(.95)
    heldout["prediction"] = heldout[selected]
    heldout["abs_error"] = (heldout.prediction - heldout.target).abs()
    heldout["flag"] = heldout.abs_error > heldout.station.map(threshold)
    report = {
        "events": len(raw), "horizon_hours": HORIZON, "selected_model": selected,
        "splits": {"train": len(train), "validation": len(val), "test": len(heldout)},
        "test_scores": summary, "flag_threshold_pct_point": threshold.to_dict(),
        "flagged": {name: int(group.flag.sum()) for name, group in heldout.groupby("station")},
    }
    draw(raw, heldout, report)
    (HERE / "reports" / "metrics.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    heldout[["station", "target_time", "target", "prediction", "abs_error", "flag"]].to_csv(
        HERE / "reports" / "predictions.csv", index=False, float_format="%.6f",
    )
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=Path)
    args = parser.parse_args()
    with threadpool_limits(limits=2):
        if args.events:
            prepare(args.events)
        else:
            run()
