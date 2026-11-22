"""Tests for afdc_stations_pipeline - AFDC alt-fuel station counts."""

import datetime
import json
import os
import sys
from unittest.mock import MagicMock

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)

import afdc_stations_pipeline as af  # noqa: E402

SAMPLE = {
    "total_results": 100355,
    "station_counts": {
        "fuels": {
            "BD":  {"total": 2299},
            "E85": {"total": 5051},
            "ELEC": {"total": 286311, "stations": {"total": 87294}},
            "HY":  {"total": 62},
            "LNG": {"total": 65},
            "CNG": {"total": 1370},
            "LPG": {"total": 2961},
            "RD":  {"total": 1253},
        }
    },
}


def _fake_response(payload, status: int = 200):
    resp = MagicMock()
    resp.status_code = status
    resp.text = json.dumps(payload)
    resp.json.return_value = payload
    return resp


class TestSnapshot:
    def test_counts_parsed_for_all_fuels(self, monkeypatch):
        monkeypatch.setattr(af.requests, "get",
                            lambda *a, **k: _fake_response(SAMPLE))

        written = {}
        monkeypatch.setattr(af, "write_partitioned",
                            lambda df, d, f: written.update(df=df) or "storage/raw/afdc/x.parquet")
        assert af.fetch_snapshot() == 1
        df = written["df"]
        assert len(df) == 1
        assert df.loc[0, "total_stations"] == 100355
        assert df.loc[0, "count_elec"] == 87294
        assert df.loc[0, "count_e85"] == 5051
        assert df.loc[0, "count_cng"] == 1370
        assert df.loc[0, "count_lpg"] == 2961
        assert df.loc[0, "count_bd"] == 2299
        assert df.loc[0, "count_lng"] == 65
        assert df.loc[0, "count_hy"] == 62
        assert df.loc[0, "count_rd"] == 1253
        assert df.loc[0, "country"] == "US"

    def test_snapshot_date_is_today(self, monkeypatch):
        monkeypatch.setattr(af.requests, "get",
                            lambda *a, **k: _fake_response(SAMPLE))
        written = {}
        monkeypatch.setattr(af, "write_partitioned",
                            lambda df, d, f: written.update(df=df) or "")
        af.fetch_snapshot()
        expected = datetime.date.today().isoformat()
        assert written["df"].loc[0, "snapshot_date"] == expected

    def test_429_retry_then_success(self, monkeypatch):
        calls = []
        monkeypatch.setattr(af.time, "sleep", lambda s: None)

        def fake_get(url, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                return _fake_response({}, 429)
            return _fake_response(SAMPLE)

        monkeypatch.setattr(af.requests, "get", fake_get)
        monkeypatch.setattr(af, "write_partitioned", lambda df, d, f: "")
        assert af.fetch_snapshot() == 1

    def test_failure_write_not_called(self, monkeypatch):
        monkeypatch.setattr(af.requests, "get",
                            lambda *a, **k: _fake_response({}, 500))
        monkeypatch.setattr(af.time, "sleep", lambda s: None)
        written = []
        monkeypatch.setattr(af, "write_partitioned", lambda *a, **k: written.append(1))
        assert af.fetch_snapshot() == 0
        assert not written

    def test_elec_missing_stations_falls_back_to_total(self, monkeypatch):
        payload = json.loads(json.dumps(SAMPLE))
        del payload["station_counts"]["fuels"]["ELEC"]["stations"]
        monkeypatch.setattr(af.requests, "get", lambda *a, **k: _fake_response(payload))
        written = {}
        monkeypatch.setattr(af, "write_partitioned",
                            lambda df, d, f: written.update(df=df) or "")
        af.fetch_snapshot()
        assert written["df"].loc[0, "count_elec"] == 286311


    def test_same_month_runs_write_separate_files(self, monkeypatch):
        monkeypatch.setattr(af.requests, "get",
                            lambda *a, **k: _fake_response(SAMPLE))
        names = []
        monkeypatch.setattr(af, "write_partitioned",
                            lambda df, d, f: names.append(f) or "")
        af.fetch_snapshot()
        assert names == [f"afdc_station_counts_{datetime.date.today():%Y%m%d}.parquet"]

    def test_response_without_counts_writes_nothing(self, monkeypatch):
        monkeypatch.setattr(af.requests, "get",
                            lambda *a, **k: _fake_response({"total_results": 0}))
        written = []
        monkeypatch.setattr(af, "write_partitioned", lambda *a, **k: written.append(1))
        assert af.fetch_snapshot() == 0
        assert not written


class TestMain:
    def test_has_main(self):
        assert callable(af.main)

    def test_main_exits_nonzero_when_nothing_written(self, monkeypatch):
        monkeypatch.setattr(af, "fetch_snapshot", lambda: 0)
        with pytest.raises(SystemExit) as exc:
            af.main()
        assert exc.value.code == 1

    def test_main_exits_cleanly_on_success(self, monkeypatch):
        monkeypatch.setattr(af, "fetch_snapshot", lambda: 1)
        af.main()