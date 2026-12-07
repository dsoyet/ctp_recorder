"""Bounded callback intake, Parquet publication and crash recovery."""

import json
import logging
import os
import shutil
import threading
from collections import defaultdict
from pathlib import Path
from queue import Empty, Full, Queue
from time import monotonic, sleep, time_ns
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from .schema import (
    INSTRUMENT,
    SCHEMAS,
    STATUS,
    archive_row,
    normalize,
    partition_value,
    trading_date,
)

LOG = logging.getLogger(__name__)
GIB = 2**30
STOP = object()


def sync_directory(directory):
    if os.name != "nt":
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def ensure_directory(directory):
    if directory.exists():
        return
    ensure_directory(directory.parent)
    directory.mkdir(exist_ok=True)
    sync_directory(directory.parent)


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}-{uuid4().hex}.tmp")
    try:
        with temporary.open("x", encoding="utf-8") as stream:
            json.dump(value, stream, ensure_ascii=False, default=str, allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        for delay in (0.01, 0.04, 0.1, None):
            try:
                os.replace(temporary, path)
                break
            except PermissionError:
                if os.name != "nt" or delay is None:
                    raise
                sleep(delay)
        sync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


class ParquetStore:
    def __init__(self, root, settings):
        self.root = root
        self.settings = settings
        self.raw = root / "raw" / "ctp"
        self.staging = root / "staging"
        ensure_directory(root)

    def check_disk(self):
        free = shutil.disk_usage(self.root).free
        if free < self.settings.min_free_gib * GIB:
            raise OSError("disk minimum free space reached")
        return free

    def _publish(self, staged, final):
        ensure_directory(final.parent)
        try:
            os.link(staged, final)
        except FileExistsError:
            if not staged.samefile(final):
                raise
        sync_directory(final.parent)
        staged.unlink()
        sync_directory(staged.parent)

    def write(self, kind, partition, rows, run_id):
        self.check_disk()
        first = rows[0].get("receive_seq", rows[0].get("snapshot_ns"))
        last = rows[-1].get("receive_seq", first)
        relative = Path(
            kind,
            *(f"{key}={partition_value(value)}" for key, value in partition.items()),
            f"part-{run_id}-{first}-{last}-{len(rows)}-{uuid4().hex}.parquet",
        )
        final = self.raw / relative
        staged = self.staging / relative.with_suffix(".partial")
        ensure_directory(staged.parent)
        with staged.open("xb") as stream:
            pq.write_table(
                pa.Table.from_pylist(rows, schema=SCHEMAS[kind]),
                stream,
                compression="zstd",
                compression_level=self.settings.zstd_level,
                write_page_checksum=True,
            )
            stream.flush()
            os.fsync(stream.fileno())
        sync_directory(staged.parent)
        self._publish(staged, final)
        return final

    def recover(self, incident):
        for staged in sorted(self.staging.rglob("*.partial")):
            relative = staged.relative_to(self.staging)
            if relative.parts[0] not in SCHEMAS:
                continue
            final = self.raw / relative.with_suffix(".parquet")
            try:
                # Explicit ownership closes the handle even if the Parquet constructor fails.
                with (
                    staged.open("rb") as source,
                    pq.ParquetFile(source, page_checksum_verification=True) as parquet,
                ):
                    expected = int(staged.stem.rsplit("-", 2)[-2])
                    if (
                        not parquet.schema_arrow.equals(
                            SCHEMAS[relative.parts[0]], check_metadata=True
                        )
                        or parquet.metadata.num_rows != expected
                    ):
                        raise ValueError("Staged file has an unexpected schema or row count")
                    for _ in parquet.iter_batches():
                        pass
            except (pa.ArrowInvalid, pa.ArrowIOError, ValueError) as exc:
                quarantine = (
                    self.root
                    / "quarantine"
                    / relative.with_name(f"{staged.stem}-{uuid4().hex}.incomplete")
                )
                ensure_directory(quarantine.parent)
                incident(
                    "incomplete_parquet", path=relative.as_posix(), error_type=type(exc).__name__
                )
                os.replace(staged, quarantine)
                sync_directory(quarantine.parent)
                sync_directory(staged.parent)
            else:
                self._publish(staged, final)
                incident("recovered_parquet", path=relative.as_posix())


class Intake:
    def __init__(self, capacity, run_id):
        self.queue = Queue(capacity)
        self.run_id = run_id
        self.lock = threading.Lock()
        self.catalogue = {}
        self.session_date = None
        self.tick_date = None
        self._last_raw_tick_day = None
        self.seen = set()
        self.seen_total = set()
        self.received = self.written = self.dropped = self.peak = 0
        self.drop_first_ns = self.drop_last_ns = None
        self.drop_first_seq = self.drop_last_seq = None
        self.last_receive_ns = self.last_write_ns = None
        self.write_failures = self.control_drops = 0
        self.sequence = 0
        self.changed = threading.Event()
        self.accepting = True

    def tick(self, raw, received_ns):
        with self.lock:
            if not self.accepting:
                return
            self.sequence += 1
            self.received += 1
            self.last_receive_ns = received_ns
            symbol = raw.get("InstrumentID")
            exchange = raw.get("ExchangeID") or ""
            metadata = self.catalogue.get((exchange, symbol))
            if metadata is None:
                metadata = self.catalogue.get(symbol, {})
            if symbol:
                self.seen.add(symbol)
                self.seen_total.add((exchange or metadata.get("ExchangeID"), symbol))
            raw_day = raw.get("TradingDay")
            if raw_day != self._last_raw_tick_day:
                self._last_raw_tick_day = raw_day
                if trading_date(raw_day) and (self.tick_date is None or raw_day > self.tick_date):
                    self.tick_date = raw_day
                    self.changed.set()
            envelope = ("ticks", (raw, received_ns, self.sequence, metadata, self.session_date))
            try:
                self.queue.put_nowait(envelope)
            except Full:
                self.dropped += 1
                if self.drop_first_ns is None:
                    self.drop_first_ns = received_ns
                    self.drop_first_seq = self.sequence
                self.drop_last_ns = received_ns
                self.drop_last_seq = self.sequence
                self.changed.set()
                return
            self.peak = max(self.peak, self.queue.qsize())

    def capture_status(self, raw, received_ns, partition):
        with self.lock:
            if not self.accepting:
                return
            self.sequence += 1
            try:
                self.queue.put_nowait(
                    ("instrument_status", (raw, received_ns, self.sequence, partition))
                )
            except Full:
                self.control_drops += 1
                self.changed.set()

    def stats(self):
        with self.lock:
            return dict(
                received=self.received,
                written=self.written,
                dropped=self.dropped,
                queue_peak=self.peak,
                queue_length=self.queue.qsize(),
                last_receive_ns=self.last_receive_ns,
                last_write_ns=self.last_write_ns,
                write_failures=self.write_failures,
                seen=len(self.seen_total),
                instrument_status_drops=self.control_drops,
            )

    def take_drops(self):
        with self.lock:
            if self.drop_first_ns is None:
                return None
            result = dict(
                start_ns=self.drop_first_ns,
                end_ns=self.drop_last_ns,
                first_seq=self.drop_first_seq,
                last_seq=self.drop_last_seq,
                cumulative_dropped=self.dropped,
            )
            self.drop_first_ns = None
            return result


class Writer(threading.Thread):
    def __init__(self, store, intake):
        super().__init__(name="parquet-writer")
        self.store = store
        self.intake = intake
        self.error = None
        self.buffers = defaultdict(list)
        self.pending = 0
        self.published_days = set()

    def run(self):
        try:
            self._work()
        except Exception as exc:
            with self.intake.lock:
                self.intake.write_failures += 1
            self.error = exc
            self.intake.changed.set()

    def _work(self):
        deadline = monotonic() + self.store.settings.flush_seconds
        while True:
            try:
                item = self.intake.queue.get(timeout=max(0, deadline - monotonic()))
            except Empty:
                item = None
            if item is STOP:
                self._flush()
                return
            if item:
                self._accept(*item)
            if self.pending >= self.store.settings.batch_rows or monotonic() >= deadline:
                self._flush()
                deadline = monotonic() + self.store.settings.flush_seconds

    def _accept(self, kind, payload):
        run = self.intake.run_id
        if kind == "ticks":
            raw, ns, seq, instrument, session_date = payload
            partition, row = normalize(raw, ns, seq, run, instrument, session_date)
            self.buffers[(kind, partition)].append(row)
        elif kind == "instrument_status":
            raw, ns, seq, partition = payload
            row = archive_row(raw, STATUS, receive_ns=ns, receive_seq=seq, run_id=run)
            self.buffers[(kind, (partition,))].append(row)
        elif kind == "instruments":
            day, ns, raw_rows = payload
            rows = [archive_row(raw, INSTRUMENT, snapshot_ns=ns, run_id=run) for raw in raw_rows]
            self.store.write(kind, {"trading_date": day}, rows, run)
            with self.intake.lock:
                self.published_days.add(day)
            return
        self.pending += 1

    def _flush(self):
        for (kind, values), rows in self.buffers.items():
            keys = ("exchange", "trading_date") if kind == "ticks" else ("trading_date",)
            self.store.write(kind, dict(zip(keys, values, strict=True)), rows, self.intake.run_id)
            if kind == "ticks":
                with self.intake.lock:
                    self.intake.written += len(rows)
                    self.intake.last_write_ns = time_ns()
                    self.published_days.add(values[-1])
        self.pending = 0
        self.buffers.clear()

    def drain(self):
        while self.is_alive():
            try:
                self.intake.queue.put(STOP, timeout=0.2)
            except Full:
                continue
            break
        self.join()
