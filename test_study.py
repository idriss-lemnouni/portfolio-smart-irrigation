import json

import pandas as pd
import pytest

from serve import records_and_latency
from study import HERE, TEST_START, TRAIN_END, load, make_features, split_rolling


def test_hourly_sources_and_target_boundaries():
    data = load()
    assert data.groupby("station").size().to_list() == [744, 744]
    frame, fields = make_features(data)
    assert "target" not in fields and "target_time" not in fields
    train, validation, test = split_rolling(frame)
    assert train.target_time.max() < TRAIN_END <= validation.station_time.min()
    assert validation.target_time.max() < TEST_START <= test.station_time.min()
    assert test.target_time.sub(test.station_time).eq(pd.Timedelta(hours=3)).all()


def test_replay_duplicates_and_latency():
    row = {"event_id": "same", "station": "2036", "station_time": "2024-05-01T00:00:00",
           "temp_c": 14, "moisture_pct": 22, "rh_pct": 65, "rain_mm": 0, "valid": True,
           "spark_time": "2024-05-20T12:00:02Z", "broker_time": "2024-05-20T12:00:00Z"}
    records, p95 = records_and_latency(pd.DataFrame([row, row]))
    assert len(records) == 1 and p95 == 2
    with pytest.raises(ValueError, match="conflicting source"):
        records_and_latency(pd.DataFrame([row, row | {"temp_c": 15}]))


def test_capture_of_real_replay_if_available():
    path = HERE / "reports" / "replay-verification.json"
    if not path.exists():
        pytest.skip("Run replay.ps1 for the integration evidence.")
    evidence = json.loads(path.read_text(encoding="utf-8-sig"))
    assert evidence["first"]["received"] == 1488
    assert evidence["second"]["received"] == 2976
    assert evidence["first"]["database_rows"] == evidence["second"]["database_rows"] == 1488
    assert evidence["first"]["daily_groups"] == evidence["second"]["daily_groups"] == 62


def test_dashboard_switches_stations():
    from streamlit.testing.v1 import AppTest

    app = AppTest.from_file(str(HERE / "dashboard.py"), default_timeout=30).run()
    assert not app.exception
    assert len(app.get("plotly_chart")) == 2
    before = app.metric[0].value
    app.selectbox[0].select("2036").run()
    assert not app.exception and app.metric[0].value != before
