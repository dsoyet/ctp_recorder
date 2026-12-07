"""Simulate CTP callbacks and measure Parquet publication end to end."""

import argparse
import json
import platform
import tempfile
import threading
from pathlib import Path
from time import perf_counter, sleep, time_ns
from uuid import uuid4

import duckdb
import psutil
import pyarrow as pa

from ctp_recorder.config import EXCHANGES, Storage
from ctp_recorder.reporting import inspect
from ctp_recorder.schema import CHINA, PRICE_MAX, RAW_FLOATS
from ctp_recorder.storage import Intake, ParquetStore, Writer


def scenario(root, count, frequency, seconds, burst):
    from datetime import datetime

    store = ParquetStore(root, Storage(min_free_gib=0, warn_free_gib=0, flush_seconds=2))
    intake = Intake(store.settings.queue_capacity, uuid4().hex)
    local = datetime.now(CHINA)
    day = local.strftime("%Y%m%d")
    tick_time = local.strftime("%H:%M:%S")
    template = {key: 100.25 for key in RAW_FLOATS}
    template.update(
        {f"{side}Price{level}": PRICE_MAX for side in ("Bid", "Ask") for level in range(2, 6)}
    )
    template.update(
        {
            f"{side}Volume{level}": int(level == 1)
            for side in ("Bid", "Ask")
            for level in range(1, 6)
        }
    )
    instruments = [
        dict(
            template,
            InstrumentID=f"p{i % 64}{i:05d}",
            ExchangeID=EXCHANGES[i % 6],
            TradingDay=day,
            ActionDay=day,
            UpdateTime=tick_time,
            Volume=100,
            ExchangeInstID="",
            UpdateMillisec=0,
            reserve1="",
            reserve2="",
        )
        for i in range(count)
    ]
    intake.catalogue = {
        row["InstrumentID"]: {"ProductID": f"p{i % 64}"} for i, row in enumerate(instruments)
    }
    process = psutil.Process()
    baseline = peak = process.memory_info().rss
    finished = threading.Event()

    def sample_rss():
        nonlocal peak
        while not finished.wait(0.02):
            peak = max(peak, process.memory_info().rss)

    sampler = threading.Thread(target=sample_rss)
    sampler.start()
    writer = Writer(store, intake)
    writer.start()
    started = perf_counter()
    rounds = int(seconds * frequency)
    try:
        for wave in range(rounds):
            delay = started + wave / frequency - perf_counter()
            if delay > 0:
                sleep(delay)
            for repeat in range(burst if wave == rounds // 2 else 1):
                for row in instruments:
                    raw = dict(row, UpdateMillisec=(wave * 137 + repeat) % 1000)
                    intake.tick(raw, time_ns())
        finished_feed = perf_counter()
    finally:
        writer.drain()
        elapsed = perf_counter() - started
        finished.set()
        sampler.join()
    if writer.error:
        raise writer.error
    stats = intake.stats()
    readback = inspect(store.raw, None)
    expected = count * (rounds - 1 + burst)
    if readback["ticks"] != stats["written"] or expected != stats["written"] + stats["dropped"]:
        raise RuntimeError("Benchmark counters and DuckDB readback disagree")
    return {
        "instruments": count,
        "frequency_hz_per_instrument": frequency,
        "burst_wave_multiplier": burst,
        "scheduled_seconds": seconds,
        "elapsed_seconds": round(elapsed, 3),
        "feed_seconds": round(finished_feed - started, 3),
        "receive_rate": round(expected / (finished_feed - started)),
        "write_rate": round(stats["written"] / elapsed),
        "received": expected,
        "published": stats["written"],
        "dropped": stats["dropped"],
        "queue_peak": stats["queue_peak"],
        "baseline_rss_mib": round(baseline / 2**20, 1),
        "peak_rss_mib": round(peak / 2**20, 1),
        "files": readback["files"],
        "parquet_bytes": readback["bytes"],
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=4)
    parser.add_argument("--root", type=Path, help="Parent for temporary benchmark data")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.seconds < 2:
        parser.error("--seconds must be at least 2")
    result = {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "logical_cpus": psutil.cpu_count(),
        "pyarrow": pa.__version__,
        "duckdb": duckdb.__version__,
        "scenario_results": [],
    }
    for count in (800, 2000, 5000, 10_000):
        for frequency, burst in ((1, 1), (4, 3)):
            with tempfile.TemporaryDirectory(prefix="ctp-recorder-bench-", dir=args.root) as folder:
                data = scenario(Path(folder), count, frequency, args.seconds, burst)
            print(json.dumps(data), flush=True)
            result["scenario_results"].append(data)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
