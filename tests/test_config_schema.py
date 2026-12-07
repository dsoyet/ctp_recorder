from datetime import datetime

import pytest

from ctp_recorder.config import default_config, load
from ctp_recorder.schema import CHINA, PRICE_MAX, TICK, normalize


def _ns(value):
    return int(datetime.fromisoformat(value).replace(tzinfo=CHINA).timestamp()) * 10**9


def test_raw_values_and_full_book():
    raw = {
        "TradingDay": "20261207",
        "InstrumentID": "m2701",
        "ExchangeID": "",
        "ActionDay": "20261204",
        "UpdateTime": "21:01:02",
        "UpdateMillisec": 20,
        "LastPrice": PRICE_MAX,
        "BidPrice1": PRICE_MAX,
        "BidVolume1": 1,
        "BidPrice2": 2050.0,
        "BidVolume2": 7,
        "AskPrice1": 0.0,
        "AskVolume1": 0,
        "AskPrice5": -10.0,
        "AskVolume5": 1,
        "Volume": 20,
        "FutureField": "new",
    }
    partition, row = normalize(
        raw, _ns("2026-12-04T21:01:02"), 9, "run", {"ExchangeID": "DCE", "ProductID": "m"}, None
    )
    assert partition == ("DCE", "2026-12-07")
    assert row["ExchangeID"] == ""
    assert row["market_ts"].isoformat() == "2026-12-04T21:01:02.020000+08:00"
    assert row["vt_symbol"] == "m2701.DCE"
    assert row["receive_seq"] == 9 and row["LastPrice"] == PRICE_MAX
    assert set(row["invalid_fields"]) == {"LastPrice", "BidPrice1"}
    assert row["valid_bid_levels"] == row["valid_ask_levels"] == 1
    assert row["extra_raw_json"] == '{"FutureField": "new"}'
    assert all(
        f"{side}{key}{n}" in TICK.names
        for side in ["Bid", "Ask"]
        for key in ["Price", "Volume"]
        for n in range(1, 6)
    )


@pytest.mark.parametrize(
    ("exchange", "receive", "action", "clock", "market_date", "source"),
    [
        ("SHFE", "2026-12-04T21:01:02", "20261204", "21:01:02", "2026-12-04", "action_day"),
        ("INE", "2026-12-05T00:00:01", "20261204", "23:59:59", "2026-12-04", "action_day"),
        ("DCE", "2026-12-05T00:00:01", "20261207", "23:59:59", "2026-12-04", "receive_nearest"),
        ("SHFE", "2026-12-05T00:00:01", "20261207", "00:00:00", "2026-12-05", "receive_nearest"),
        ("CZCE", "2026-12-05T00:00:01", "", "00:00:00", "2026-12-05", "receive_nearest"),
    ],
)
def test_night_millis_and_trading_day(exchange, receive, action, clock, market_date, source):
    raw = {
        "ActionDay": action,
        "UpdateTime": clock,
        "UpdateMillisec": 999,
        "TradingDay": "20261207",
        "InstrumentID": "X",
    }
    key, row = normalize(raw, _ns(receive), 1, "r", {"ExchangeID": exchange}, None)
    assert key == (exchange, "2026-12-07")
    assert row["market_ts"].date().isoformat() == market_date
    assert row["market_ts"].microsecond == 999000
    assert row["market_date_source"] == source


def test_malformed_time_is_preserved_and_flagged():
    key, row = normalize(
        {"UpdateTime": "12:49:63", "UpdateMillisec": 1001},
        _ns("2026-12-07T13:01:02"),
        2,
        "r",
        {},
        "2026-12-07",
    )
    assert key == ("_unknown", "2026-12-07")
    assert row["market_ts"] is None and row["UpdateTime"] == "12:49:63"
    assert set(row["invalid_fields"]) >= {"UpdateTime", "UpdateMillisec", "TradingDay"}
    assert row["trading_date_source"] == "session"


def test_config_explicit_dirs_types_and_credentials(tmp_path, monkeypatch):
    path = tmp_path / "cfg.toml"
    path.write_text(
        '[paths]\ndata="data"\n[ctp]\nmd_front="tcp://localhost:12"\n'
        'td_front="tcp://localhost:13"\nbroker_id="9999"\n',
        encoding="utf-8",
    )
    config = load(path)
    assert config.paths.data == tmp_path / "data"
    assert config.discovery.exchanges == ()
    config.ctp.validate()
    monkeypatch.delenv("CTP_USER_ID", raising=False)
    monkeypatch.setenv("CTP_PASSWORD", "example-secret")
    with pytest.raises(ValueError, match="CTP_USER_ID") as error:
        config.ctp.credentials()
    assert "example-secret" not in str(error.value)
    path.write_text("[storage]\nbatch_rows=true\n", encoding="utf-8")
    with pytest.raises(ValueError, match="batch_rows"):
        load(path)


def test_native_dirs(tmp_path, monkeypatch):
    import os
    import sys

    if sys.platform == "linux":
        for category in ("CONFIG", "DATA", "STATE", "CACHE"):
            monkeypatch.setenv(f"XDG_{category}_HOME", str(tmp_path / category))
        config = load(default_config(), missing_ok=True)
        assert default_config() == tmp_path / "CONFIG/ctp-recorder/config.toml"
        assert config.paths.data == tmp_path / "DATA/ctp-recorder/market-data"
        assert config.paths.state == tmp_path / "STATE/ctp-recorder"
        assert config.paths.log.is_relative_to(config.paths.state)
        monkeypatch.setenv("XDG_DATA_HOME", "not-absolute")
        assert load(default_config(), missing_ok=True).paths.data.is_absolute()
    elif sys.platform == "win32":
        from pathlib import Path

        config = load(default_config(), missing_ok=True)
        assert default_config().is_relative_to(Path(os.environ["APPDATA"]))
        assert config.paths.data.is_relative_to(Path(os.environ["LOCALAPPDATA"]))
        assert config.paths.state.is_relative_to(Path(os.environ["LOCALAPPDATA"]))
