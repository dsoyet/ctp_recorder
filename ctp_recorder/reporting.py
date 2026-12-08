"""Offline DuckDB verification and per-session quality reports."""

import json
from collections import defaultdict
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import unquote

import duckdb

from .config import default_paths
from .schema import CHINA
from .storage import write_json


def dates(raw, kind="ticks"):
    result = set()
    for path in (Path(raw) / kind).rglob("trading_date=*"):
        day = unquote(path.name.removeprefix("trading_date="))
        try:
            valid = day == "_unknown" or date.fromisoformat(day).isoformat() == day
        except ValueError:
            valid = False
        if valid and any(path.glob("*.parquet")):
            result.add(day)
    return result


def files(raw, kind, day=None):
    root = Path(raw) / kind
    if day is None:
        return sorted(str(path) for path in root.rglob("*.parquet"))
    partition = f"trading_date={day}/*.parquet"
    pattern = f"exchange=*/{partition}" if kind == "ticks" else partition
    return sorted(str(path) for path in root.glob(pattern))


def rows(cursor):
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, values, strict=True)) for values in cursor.fetchall()]


def _reader(connection, paths):
    connection.read_parquet(paths, hive_partitioning=False, filename=True).create_view("source")


@contextmanager
def _connect(state, **options):
    state = default_paths().state if state is None else Path(state).resolve()
    extensions = state / "duckdb-extensions"
    extensions.mkdir(parents=True, exist_ok=True)
    if int(duckdb.__version__.split(".", 1)[0]) >= 2:
        options["extension_directories"] = [str(extensions)]
    else:
        options["extension_directory"] = str(extensions)
    options.setdefault("temp_directory", str(state / "duckdb-temp"))
    secrets = str(state / "duckdb-secrets")
    options["secret_directory"] = secrets
    with duckdb.connect(config=options) as connection:
        # DuckDB 1.4.1 requires SET to update the persistent secret store.
        connection.execute("SET secret_directory = ?", [secrets])
        yield connection


def inspect(raw, day, *, state=None):
    paths = files(raw, "ticks", day)
    if not paths:
        return dict(files=0, ticks=0, bytes=0, instruments=0)
    with _connect(state, threads=2) as connection:
        _reader(connection, paths)
        result = rows(
            connection.execute("""
            SELECT count(*) AS ticks, count(DISTINCT vt_symbol) AS instruments,
                   min(receive_ns) AS first_receive_ns, max(receive_ns) AS last_receive_ns
            FROM source
        """)
        )[0]
    return dict(result, files=len(paths), bytes=sum(Path(path).stat().st_size for path in paths))


def list_instruments(raw, day, *, state=None):
    paths = files(raw, "instruments", day)
    if not paths:
        return []
    with _connect(state, threads=2) as connection:
        _reader(connection, paths)
        return rows(
            connection.execute("""
            SELECT * EXCLUDE (filename)
            FROM source
            QUALIFY snapshot_ns = max(snapshot_ns) OVER ()
            ORDER BY ExchangeID, InstrumentID
        """)
        )


def read_events(path):
    with path.open("rb") as handle:
        for line in handle:
            if line.endswith(b"\n"):
                try:
                    yield json.loads(line)
                except (UnicodeError, json.JSONDecodeError):
                    # The journal retains incomplete writes for inspection.
                    continue


def _gaps(root, day, date_ranges):
    gaps = []
    for path in sorted((root / "manifests").glob("events-*.jsonl")):
        open_gaps = {}
        for event in read_events(path):
            if event["event"] == "md_gap_open":
                open_gaps[event["gap_id"]] = event
            elif event["event"] == "md_gap_close" and event["gap_id"] in open_gaps:
                start = open_gaps.pop(event["gap_id"])
                gaps.append(
                    dict(
                        start_ns=start["time_ns"],
                        end_ns=event["time_ns"],
                        dates={start.get("trading_date"), event.get("trading_date")},
                        reason=start["reason"],
                        run_id=start["run_id"],
                    )
                )
            elif event["event"] in {"process_gap", "queue_overflow"}:
                gaps.append(
                    dict(
                        start_ns=event["start_ns"],
                        end_ns=event["end_ns"],
                        dates={event.get("trading_date")},
                        reason=event["event"],
                        run_id=event["run_id"],
                    )
                )
        for start in open_gaps.values():
            gaps.append(
                dict(
                    start_ns=start["time_ns"],
                    end_ns=None,
                    dates={start.get("trading_date")},
                    reason=start["reason"],
                    run_id=start["run_id"],
                )
            )

    # Assign using observed reception coverage and the natural day as a fallback.
    midnight = (
        datetime.combine(date.fromisoformat(day), datetime.min.time(), CHINA)
        if day != "_unknown"
        else None
    )
    if midnight:
        date_ranges.append(
            (
                int(midnight.timestamp()) * 10**9,
                int((midnight + timedelta(days=1)).timestamp()) * 10**9,
            )
        )
    result = []
    for gap in gaps:
        known_dates = gap.pop("dates")
        if day in known_dates or any(
            gap["start_ns"] <= end and (gap["end_ns"] is None or gap["end_ns"] >= start)
            for start, end in date_ranges
        ):
            result.append(gap)
    return result


QUALITY_SQL = """
WITH ordered AS (
    SELECT *,
           lag(market_ts IGNORE NULLS) OVER (
               PARTITION BY resolved_exchange, InstrumentID, run_id ORDER BY receive_seq
           ) AS previous_ts,
           row_number() OVER (
               PARTITION BY resolved_exchange, InstrumentID, market_ts ORDER BY receive_ns,
                                                                            run_id, receive_seq
           ) AS timestamp_occurrence
    FROM source
), quality AS (
    SELECT resolved_exchange AS exchange, product_id AS product, InstrumentID AS instrument,
           CASE WHEN grouping(InstrumentID) = 0 THEN 'instrument'
                WHEN grouping(product_id) = 0 THEN 'product' ELSE 'exchange' END AS level,
           count(*) AS ticks, min(market_ts) AS first_market_ts, max(market_ts) AS last_market_ts,
           min(receive_ns) AS first_receive_ns, max(receive_ns) AS last_receive_ns,
           count(*) FILTER (WHERE market_ts IS NOT NULL AND timestamp_occurrence > 1)
               AS duplicate_timestamps,
           coalesce(sum(len(invalid_fields)), 0) AS invalid_fields,
           count(*) FILTER (WHERE market_ts < previous_ts) AS out_of_order_timestamps,
           count(*) FILTER (WHERE market_ts IS NULL) AS missing_market_timestamps,
           avg(valid_bid_levels) AS avg_valid_bid_levels, max(valid_bid_levels) AS max_valid_bid_levels,
           avg(valid_ask_levels) AS avg_valid_ask_levels, max(valid_ask_levels) AS max_valid_ask_levels
    FROM ordered
    GROUP BY GROUPING SETS ((resolved_exchange), (resolved_exchange, product_id),
                           (resolved_exchange, product_id, InstrumentID))
), distinct_files AS (
    SELECT DISTINCT resolved_exchange, product_id, InstrumentID, filename FROM source
), membership AS (
    SELECT DISTINCT resolved_exchange AS exchange, product_id AS product, InstrumentID AS instrument,
           filename, CASE WHEN grouping(InstrumentID) = 0 THEN 'instrument'
                          WHEN grouping(product_id) = 0 THEN 'product' ELSE 'exchange' END AS level
    FROM distinct_files
    GROUP BY GROUPING SETS ((resolved_exchange, filename), (resolved_exchange, product_id, filename),
                           (resolved_exchange, product_id, InstrumentID, filename))
), sizes AS (
    SELECT exchange, product, instrument, level, sum(bytes) AS containing_file_bytes
    FROM membership JOIN file_sizes USING (filename)
    GROUP BY exchange, product, instrument, level
)
SELECT quality.*, containing_file_bytes
FROM quality JOIN sizes ON quality.exchange = sizes.exchange AND quality.level = sizes.level
                   AND quality.product IS NOT DISTINCT FROM sizes.product
                   AND quality.instrument IS NOT DISTINCT FROM sizes.instrument
ORDER BY exchange, product NULLS FIRST, instrument NULLS FIRST
"""


def report(root, day, *, scratch=None, state=None):
    raw = root / "raw" / "ctp"
    paths = files(raw, "ticks", day)
    sizes = [(path, Path(path).stat().st_size) for path in paths]
    quality = []
    if paths:
        options = {"threads": 2, "memory_limit": "2GB", "TimeZone": "Asia/Shanghai"}
        if scratch:
            options["temp_directory"] = str(scratch)
        with _connect(state, **options) as connection:
            _reader(connection, paths)
            connection.execute("CREATE TEMP TABLE file_sizes (filename VARCHAR, bytes BIGINT)")
            import pyarrow as pa

            connection.register(
                "file_sizes_input",
                pa.table(
                    {
                        "filename": paths,
                        "bytes": [size for _, size in sizes],
                    }
                ),
            )
            connection.execute("INSERT INTO file_sizes SELECT * FROM file_sizes_input")
            quality = rows(connection.execute(QUALITY_SQL))
    coverage = [
        (row["first_receive_ns"], row["last_receive_ns"])
        for row in quality
        if row["level"] == "exchange"
    ]
    gaps = _gaps(root, day, coverage)
    counts = defaultdict(int)
    for row in quality:
        counts[row["level"]] += 1
    result = dict(
        trading_date=day,
        generated_at=datetime.now(UTC).isoformat(),
        file_count=len(paths),
        file_bytes=sum(size for _, size in sizes),
        group_counts=dict(counts),
        groups=quality,
        connection_gaps=[gap for gap in gaps if gap["reason"] != "queue_overflow"],
        known_queue_overflow=[gap for gap in gaps if gap["reason"] == "queue_overflow"],
    )
    write_json(root / "reports" / f"{day}.json", result)
    return result
