"""Idempotently merge Spark delivery records and export station/day rollups."""

import argparse
import io
import json
import re
import subprocess
from pathlib import Path

import pandas as pd


HERE = Path(__file__).resolve().parent
COLUMNS = ["event_id", "station", "station_time", "moisture_pct", "temp_c", "rh_pct", "rain_mm"]


def records_and_latency(frame):
    clean = frame.loc[frame.valid].copy()
    duplicate_counts = clean.groupby("event_id")[COLUMNS[1:]].nunique(dropna=False)
    if (duplicate_counts > 1).any().any():
        raise ValueError("The same identity contains conflicting source values.")
    latency = (pd.to_datetime(clean.spark_time, utc=True) - pd.to_datetime(clean.broker_time, utc=True)).dt.total_seconds()
    if not latency.ge(0).all():
        raise ValueError("Kafka and Spark clocks are not aligned.")
    return clean[COLUMNS].drop_duplicates(subset="event_id"), round(float(latency.quantile(.95)), 3)


def serve(run):
    if not re.fullmatch(r"[a-z0-9-]{1,35}", run):
        raise ValueError("Invalid replay identifier.")
    folder = HERE / "runs" / run
    frame = pd.read_parquet(folder / "events")
    unique, p95 = records_and_latency(frame)
    if not len(unique):
        raise ValueError("No valid observations to ingest.")
    buffer = io.StringIO()
    unique.to_csv(buffer, index=False, lineterminator="\n")
    statement = f"""
BEGIN;
CREATE TABLE IF NOT EXISTS observations (
  run_id text, event_id text, station text, station_time timestamp,
  moisture_pct numeric, temp_c numeric, rh_pct numeric, rain_mm numeric,
  PRIMARY KEY (run_id, event_id),
  UNIQUE (run_id, station, station_time)
);
CREATE TEMP TABLE delivery_stage (event_id text, station text, station_time timestamp,
  moisture_pct numeric, temp_c numeric, rh_pct numeric, rain_mm numeric);
COPY delivery_stage FROM STDIN WITH (FORMAT csv, HEADER true);
{buffer.getvalue()}\\.
INSERT INTO observations
SELECT '{run}', * FROM delivery_stage
ON CONFLICT (run_id, event_id) DO NOTHING;
SELECT count(*) FROM observations WHERE run_id='{run}';
COPY (
  SELECT station, station_time::date AS day, count(*) AS n,
    round(avg(moisture_pct), 6) AS moisture_pct, round(avg(temp_c), 6) AS temp_c,
    round(sum(rain_mm), 6) AS rain_mm
  FROM observations WHERE run_id='{run}' GROUP BY station, station_time::date ORDER BY station, day
) TO STDOUT WITH (FORMAT csv, HEADER true);
COMMIT;
"""
    answer = subprocess.run(
        ["docker", "compose", "exec", "-T", "postgres", "psql", "-X", "-qAt", "-U", "scan", "-d",
         "irrigation", "-v", "ON_ERROR_STOP=1"],
        cwd=HERE, input=statement, encoding="utf-8", capture_output=True, check=True, timeout=45,
    )
    total, _, csv = answer.stdout.partition("\n")
    if int(total) != len(unique):
        raise ValueError("PostgreSQL row count differs from validated Spark events.")
    days = pd.read_csv(io.StringIO(csv), dtype={"station": str})
    if days.n.sum() != len(unique):
        raise ValueError("Daily SQL aggregates differ from stored event count.")
    return {"received": len(frame), "valid": int(frame.valid.sum()),
            "database_rows": int(total), "daily_groups": len(days), "p95_seconds": p95}, csv


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id")
    parser.add_argument("phase", choices=["first", "second"])
    args = parser.parse_args()
    metrics, daily = serve(args.run_id)
    folder = HERE / "runs" / args.run_id
    (folder / f"{args.phase}-daily.csv").write_text(daily, encoding="utf-8", newline="\n")
    (folder / f"{args.phase}-db.json").write_text(json.dumps(metrics, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(metrics, indent=2))
