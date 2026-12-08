import os
import subprocess
import sys
from dataclasses import replace
from datetime import datetime

import pyarrow.parquet as pq
import pytest

from ctp_recorder.config import Storage
from ctp_recorder.reporting import _connect, inspect, report
from ctp_recorder.schema import CHINA, TICK
from ctp_recorder.storage import Intake, ParquetStore, Writer

NS = int(datetime(2026, 12, 7, 9, 0, tzinfo=CHINA).timestamp()) * 10**9
DAY = "2026-12-07"
RAW = {
    "TradingDay": "20261207",
    "ActionDay": "20261207",
    "InstrumentID": "m2701",
    "ExchangeID": "DCE",
    "UpdateTime": "09:00:01",
    "UpdateMillisec": 1,
}
SETTINGS = Storage(batch_rows=5, min_free_gib=0, warn_free_gib=0)


def test_duckdb_runtime_directories_follow_application_state(tmp_path):
    import duckdb

    state = tmp_path / "state"
    extensions = str(state / "duckdb-extensions")
    with _connect(state) as connection:
        if int(duckdb.__version__.split(".", 1)[0]) >= 2:
            assert connection.execute("SELECT current_setting('extension_directories')").fetchone() == (
                [extensions],
            )
        else:
            assert connection.execute("SELECT current_setting('extension_directory')").fetchone() == (
                extensions,
            )
        assert connection.execute(
            "SELECT current_setting('secret_directory'), current_setting('temp_directory')"
        ).fetchone() == (str(state / "duckdb-secrets"), str(state / "duckdb-temp"))
    assert (state / "duckdb-extensions").is_dir()


def test_batches_keep_duplicates_order_and_raw_schema(tmp_path):
    store = ParquetStore(tmp_path, SETTINGS)
    intake = Intake(30, "run")
    writer = Writer(store, intake)
    writer.start()
    for i in range(11):
        intake.tick(dict(RAW, UpdateMillisec=0 if i == 9 else 1), NS + i)
    writer.drain()
    assert writer.error is None
    assert intake.stats()["written"] == 11
    paths = sorted(store.raw.rglob("*.parquet"))
    assert len(paths) == 3
    assert all(pq.ParquetFile(path).schema_arrow.equals(TICK) for path in paths)
    assert all(
        pq.ParquetFile(path).metadata.row_group(0).column(0).compression == "ZSTD" for path in paths
    )
    assert inspect(store.raw, DAY, state=tmp_path / "state")["ticks"] == 11
    result = report(tmp_path, DAY, state=tmp_path / "state")
    row = next(item for item in result["groups"] if item["level"] == "instrument")
    assert (row["ticks"], row["duplicate_timestamps"], row["out_of_order_timestamps"]) == (11, 9, 1)
    assert row["containing_file_bytes"] == result["file_bytes"]


def test_overflow_records_sequence_range_and_keeps_accepted_ticks():
    intake = Intake(2, "run")
    for i in range(4):
        intake.tick(RAW, NS + i)
    assert intake.stats()["dropped"] == 2
    assert intake.stats()["queue_peak"] == 2
    events = intake.take_drops()
    assert (events["first_seq"], events["last_seq"]) == (3, 4)
    assert intake.take_drops() is None


def test_invalid_trading_day_cannot_block_later_valid_day():
    intake = Intake(4, "run")
    intake.tick(dict(RAW, TradingDay="99999999"), NS)
    assert intake.tick_date is None
    intake.tick(RAW, NS)
    intake.tick(dict(RAW, ExchangeID="SHFE", TradingDay="20261208"), NS)
    assert intake.tick_date == "20261208"
    assert intake.stats()["seen"] == 2


def test_minimum_disk_stops_writes(tmp_path):
    store = ParquetStore(tmp_path, replace(SETTINGS, min_free_gib=10**6))
    intake = Intake(10, "run")
    writer = Writer(store, intake)
    writer.start()
    intake.tick(RAW, NS)
    writer.drain()
    assert isinstance(writer.error, OSError)
    assert intake.stats()["write_failures"] == 1
    assert not list(store.raw.rglob("*.parquet"))


def test_recover_after_process_exit_and_quarantine_partial(tmp_path):
    child = """
import sys, os
from pathlib import Path
from ctp_recorder.config import Storage
from ctp_recorder.storage import ParquetStore
from ctp_recorder.schema import normalize
store = ParquetStore(Path(sys.argv[1]), Storage(min_free_gib=0))
store._publish = lambda *args: os._exit(91)
key, row = normalize(dict(TradingDay="20261207", ExchangeID="DCE"), 10, 1, "crash", {}, None)
store.write("ticks", dict(zip(("exchange", "trading_date"), key)), [row], "crash")
"""
    result = subprocess.run([sys.executable, "-c", child, str(tmp_path)], timeout=30, check=False)
    assert result.returncode == 91
    store = ParquetStore(tmp_path, SETTINGS)
    good = next(store.staging.rglob("*.partial"))
    bad = good.with_name("part-other-1-1-1-bad.partial")
    bad.write_bytes(b"PAR1-torn")
    events = []
    store.recover(lambda name, **kw: events.append((name, kw)))
    assert set(name for name, _ in events) == {"recovered_parquet", "incomplete_parquet"}
    assert inspect(store.raw, DAY, state=tmp_path / "state")["ticks"] == 1
    assert len(list((tmp_path / "quarantine").rglob("*.incomplete"))) == 1
    store.recover(lambda *_args, **_kw: pytest.fail("recovery must be idempotent"))


def test_publication_never_overwrites_and_cleans_link_recovery(tmp_path):
    store = ParquetStore(tmp_path, SETTINGS)
    staged = tmp_path / "staged"
    final = tmp_path / "final"
    staged.write_text("new", encoding="utf-8")
    final.write_text("old", encoding="utf-8")
    with pytest.raises(FileExistsError):
        store._publish(staged, final)
    assert final.read_text(encoding="utf-8") == "old"
    final.unlink()
    os.link(staged, final)
    store._publish(staged, final)
    assert final.read_text(encoding="utf-8") == "new" and not staged.exists()
