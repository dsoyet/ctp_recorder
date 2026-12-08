"""Controller for discovery, native connections, publication and monitoring."""

import json
import logging
import os
import shutil
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass, field
from queue import Empty, Full, Queue
from time import monotonic, time_ns
from uuid import uuid4

import portalocker
import psutil

from .gateway import open_gateway
from .reporting import dates, files, report
from .schema import trading_date
from .storage import GIB, Intake, ParquetStore, Writer, sync_directory, write_json
from .subscriptions import Subscriptions

LOG = logging.getLogger(__name__)
HEARTBEAT_SECONDS = 2


class Journal:
    def __init__(self, root, run_id):
        self.run_id = run_id
        directory = root / "manifests"
        directory.mkdir(parents=True, exist_ok=True)
        self.path = directory / f"events-{run_id}.jsonl"

    def __call__(self, event, *, at=None, **detail):
        row = dict(
            event=event, time_ns=time_ns() if at is None else at, run_id=self.run_id, **detail
        )
        new = not self.path.exists()
        with self.path.open("ab+") as stream:
            # A killed process can leave a partial final line. Keep it in the journal.
            stream.seek(0, os.SEEK_END)
            if stream.tell():
                stream.seek(-1, os.SEEK_END)
                if stream.read(1) != b"\n":
                    stream.write(b"\n")
            stream.write((json.dumps(row, ensure_ascii=False) + "\n").encode("utf-8"))
            stream.flush()
            os.fsync(stream.fileno())
        if new:
            sync_directory(self.path.parent)


@dataclass
class Connection:
    online: bool = False
    ready: bool = False
    authenticated: bool = False
    request: int | None = None
    action: str | None = None
    attempts: int = 0
    next_action: float = 0
    reason: int = 0


@dataclass
class Query:
    reqid: int
    deadline: float
    day: str
    rows: dict = field(default_factory=dict)
    bad: bool = False


class Controller:
    def __init__(self, config, intake, gateway, journal):
        self.config = config
        self.intake = intake
        self.gateway = gateway
        self.journal = journal
        self.connections = {"md": Connection(), "td": Connection()}
        self.subscriptions = Subscriptions(config.discovery)
        self.day = None
        self.query = None
        self.next_query = 0.0
        self.reqid = 0
        self.catalogue = {}
        self.snapshot = None
        self.last_snapshot_ns = None
        self.gap_id = None
        self.previous = None
        self.last_login_day_poll = 0

    def _next_id(self):
        self.reqid += 1
        return self.reqid

    def _day(self, raw_day, now):
        day = trading_date(raw_day)
        if day and (self.day is None or day > self.day):
            self.day = day
            with self.intake.lock:
                self.intake.session_date = day
            self.next_query = now
            if self.catalogue:
                self.update_desired()
            LOG.info("trading_date_changed", extra={"detail": {"trading_date": day}})

    def open_gap(self, ns, reason):
        if self.gap_id is None:
            self.gap_id = uuid4().hex
            self.journal(
                "md_gap_open", at=ns, gap_id=self.gap_id, trading_date=self.day, reason=reason
            )

    def close_gap(self, ns):
        if self.gap_id is not None:
            self.journal("md_gap_close", at=ns, gap_id=self.gap_id, trading_date=self.day)
            self.gap_id = None

    def _front(self, ns, now, side, online, reason):
        self.connections[side] = Connection(online=online, next_action=now, reason=reason)
        LOG.info("front_state", extra={"detail": {"side": side, "online": online, "code": reason}})
        if side == "md":
            self.open_gap(ns, "md_disconnected" if not online else "md_login_pending")
            self.subscriptions.reset_session()
            with self.intake.lock:
                self.intake.seen.clear()
        else:
            self.query = None

    def _handshake_reply(self, ns, now, side, reqid, action, code, day=None):
        link = self.connections[side]
        # Some live MD fronts reply to login with request ID 0. MD has one pending login.
        unnumbered_md_login = side == "md" and action == "login" and reqid == 0
        if (
            not link.online
            or link.request is None
            or link.action != action
            or (link.request != reqid and not unnumbered_md_login)
        ):
            return
        link.request = None
        if code:
            LOG.warning(
                "ctp_handshake_failed",
                extra={
                    "detail": {
                        "side": side,
                        "action": action,
                        "code": code,
                    }
                },
            )
            return
        link.attempts = 0
        link.next_action = now
        if action == "auth":
            link.authenticated = True
            return
        link.ready = True
        self._day(day, now)
        if side == "md":
            if self.previous is not None:
                self.journal(
                    "process_gap",
                    at=ns,
                    start_ns=self.previous["sample_ns"],
                    end_ns=ns,
                    trading_date=self.previous.get("trading_date"),
                    previous_run_id=self.previous["run_id"],
                    unclean=not self.previous.get("clean_shutdown", False),
                )
                self.previous = None
            self.close_gap(ns)
        else:
            self.next_query = now
        LOG.info("ctp_login_ready", extra={"detail": {"side": side}})

    def _pump_handshake(self, now):
        for side, link in self.connections.items():
            if not link.online or link.ready or link.next_action > now:
                continue
            link.request = self._next_id()
            link.attempts += 1
            link.next_action = now + min(
                120,
                self.config.discovery.retry_seconds * 2 ** min(link.attempts - 1, 8),
            )
            if side == "td" and self.config.ctp.app_id and not link.authenticated:
                link.action = "auth"
                code = self.gateway.authenticate(link.request)
            else:
                link.action = "login"
                code = self.gateway.login(side, link.request)
            if code:
                LOG.warning(
                    "ctp_handshake_request_rejected",
                    extra={
                        "detail": {
                            "side": side,
                            "action": link.action,
                            "code": code,
                        }
                    },
                )

    def handle(self, event, now):
        name, ns, *payload = event
        if name == "front":
            self._front(ns, now, *payload)
        elif name == "login":
            side, reqid, code, day = payload
            self._handshake_reply(ns, now, side, reqid, "login", code, day)
        elif name == "auth":
            self._handshake_reply(ns, now, "td", payload[0], "auth", payload[1])
        elif name == "instrument":
            self._instrument(ns, now, *payload)
        elif name == "ack":
            subscribe, symbol, code = payload
            if self.connections["md"].ready and symbol:
                self.subscriptions.acknowledge(subscribe, symbol, code, now)
            if code:
                LOG.debug("ctp_subscription_rejected", extra={"detail": {"code": code}})
        elif name == "error":
            side, reqid, code = payload
            if side == "td" and self.query and reqid == self.query.reqid:
                self._instrument(ns, now, reqid, code, True, {})
            LOG.warning("ctp_response_error", extra={"detail": {"side": side, "code": code}})

    def _instrument(self, ns, now, reqid, code, last, data):
        query = self.query
        if not query or reqid != query.reqid:
            return
        query.bad |= bool(code)
        if data.get("InstrumentID"):
            key = (data.get("ExchangeID") or "", data["InstrumentID"])
            query.rows[key] = data
        if not last:
            return
        self.query = None
        if query.bad or not query.rows:
            self._query_failed(now, code or "empty_or_incomplete_reply")
            return
        self.catalogue = query.rows
        by_symbol = {}
        counts = {}
        for (_, symbol), raw in query.rows.items():
            by_symbol[symbol] = raw
            counts[symbol] = counts.get(symbol, 0) + 1
        self.snapshot = ("instruments", (query.day, ns, list(query.rows.values())))
        self.last_snapshot_ns = ns
        self.next_query = (
            now
            if self.day and query.day != self.day
            else (now + self.config.discovery.refresh_seconds)
        )
        # Keep the exact exchange lookup when a symbol exists at multiple exchanges.
        with self.intake.lock:
            self.intake.catalogue = {
                **{symbol: row for symbol, row in by_symbol.items() if counts[symbol] == 1},
                **query.rows,
            }
        self.update_desired()
        LOG.info(
            "catalogue_completed",
            extra={
                "detail": {
                    "trading_date": query.day,
                    "discovered": len(query.rows),
                    "desired": len(self.subscriptions.desired),
                }
            },
        )

    def _query_failed(self, now, code):
        self.query = None
        self.next_query = now + self.config.discovery.retry_seconds
        LOG.warning("ctp_instrument_query_failed", extra={"detail": {"code": code}})

    def update_desired(self):
        filt = self.config.discovery
        products = {product.casefold() for product in filt.products}
        desired = set()
        for (exchange, symbol), raw in self.catalogue.items():
            expiry = trading_date(raw.get("ExpireDate"))
            if (
                filt.exchanges
                and exchange not in filt.exchanges
                or products
                and raw.get("ProductID", "").casefold() not in products
                or expiry
                and self.day
                and expiry < self.day
                or raw.get("InstLifePhase") == "3"
            ):
                continue
            desired.add(symbol)
        self.subscriptions.replace(desired)

    def pump(self, now):
        self._day(self.intake.tick_date, now)
        if now >= self.last_login_day_poll:
            self.last_login_day_poll = now + 15
            for side, connection in self.connections.items():
                if connection.ready:
                    self._day(self.gateway.session_day(side), now)
        self._pump_handshake(now)
        if self.query and now >= self.query.deadline:
            self._query_failed(now, "query_timeout")
        if self.snapshot is not None:
            try:
                self.intake.queue.put_nowait(self.snapshot)
            except Full:
                pass
            else:
                self.snapshot = None
        if (
            self.connections["td"].ready
            and not self.query
            and self.snapshot is None
            and now >= self.next_query
        ):
            reqid = self._next_id()
            code = self.gateway.query(reqid)
            if code:
                self._query_failed(now, code)
            else:
                self.query = Query(
                    reqid, now + self.config.discovery.query_timeout_seconds, self.day or "_unknown"
                )
        if self.connections["md"].ready:
            self.subscriptions.pump(now, self.gateway.subscribe)


def _load_status(path):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def _registry_lock(directory, name):
    directory.mkdir(parents=True, exist_ok=True)
    return portalocker.Lock(directory / name, timeout=0, mode="a")


def _drain_controls(controls, controller, limit=2000):
    for _ in range(limit):
        try:
            event = controls.get_nowait()
        except Empty:
            return
        controller.handle(event, monotonic())


def run(config, stop, gateway_factory=open_gateway):
    config.paths.state.mkdir(parents=True, exist_ok=True)
    config.paths.data.mkdir(parents=True, exist_ok=True)
    with (
        _registry_lock(config.paths.state, "recorder.lock"),
        _registry_lock(config.paths.data, ".recorder.lock"),
    ):
        _run_locked(config, stop, gateway_factory)


def _run_locked(config, stop, gateway_factory):
    paths = config.paths
    run_id = uuid4().hex
    previous = _load_status(paths.state / "status.json")
    store = ParquetStore(paths.data, config.storage)
    journal = Journal(paths.data, run_id)
    if previous and previous.get("gap_id"):
        Journal(paths.data, previous["run_id"])(
            "md_gap_close",
            at=previous["sample_ns"],
            gap_id=previous["gap_id"],
            trading_date=previous["trading_date"],
        )
    store.recover(journal)
    controls = Queue()
    intake = Intake(config.storage.queue_capacity, run_id)
    with closing(gateway_factory(config, intake, controls.put_nowait)) as gateway:
        controller = Controller(config, intake, gateway, journal)
        controller.previous = previous
        _record(controller, stop, store, controls)


def _record(controller, stop, store, controls):
    config = controller.config
    paths = config.paths
    intake = controller.intake
    journal = controller.journal
    gateway = controller.gateway
    run_id = intake.run_id
    writer = Writer(store, intake)
    process = psutil.Process()
    process.cpu_percent()
    last_clock = monotonic()
    last_stats = {"received": 0, "written": 0, "instrument_status_drops": 0}
    last_sample = 0.0
    stop_request = paths.state / "stop-request.json"
    low_disk = False
    journal("process_started")
    controller.open_gap(time_ns(), "startup")
    old_dates = dates(store.raw) | dates(store.raw, "instruments")
    dirty = {
        day
        for day in old_dates
        if not (paths.data / "reports" / f"{day}.json").exists()
        or any(
            os.stat(path).st_mtime_ns > (paths.data / "reports" / f"{day}.json").stat().st_mtime_ns
            for path in files(store.raw, "ticks", day)
        )
    }

    def sample(state, clean=False, check_disk=True):
        nonlocal last_stats, last_clock, low_disk
        stats = intake.stats()
        free = shutil.disk_usage(paths.data).free
        below_warn = free < config.storage.warn_free_gib * GIB
        below_minimum = free < config.storage.min_free_gib * GIB
        if below_warn and not low_disk:
            journal("disk_low", free_bytes=free)
            LOG.warning("disk_low", extra={"detail": {"free_bytes": free}})
        low_disk = below_warn
        overflow = intake.take_drops()
        if overflow:
            journal("queue_overflow", trading_date=controller.day, **overflow)
            LOG.error("queue_overflow", extra={"detail": overflow})
        delta = stats["instrument_status_drops"] - last_stats["instrument_status_drops"]
        if delta:
            journal("instrument_status_overflow", dropped=delta, trading_date=controller.day)
            LOG.error("instrument_status_overflow", extra={"detail": {"dropped": delta}})
        with intake.lock:
            seen = intake.seen.copy()
            dirty.update(writer.published_days)
            writer.published_days.clear()
        if controller.day:
            dirty.add(controller.day)
        subscriptions = controller.subscriptions.snapshot(seen)
        instruments = subscriptions.pop("instruments")
        write_json(
            paths.state / "subscriptions.json",
            {
                "run_id": run_id,
                "trading_date": controller.day,
                "instruments": instruments,
            },
        )
        now = monotonic()
        duration = max(now - last_clock, 0.001)
        result = dict(
            **stats,
            state=state,
            run_id=run_id,
            sample_ns=time_ns(),
            clean_shutdown=clean,
            trading_date=controller.day,
            discovered=len(controller.catalogue),
            last_snapshot_ns=controller.last_snapshot_ns,
            subscriptions=subscriptions,
            connections={
                side: {
                    "front_connected": state == "running" and link.online,
                    "logged_in": state == "running" and link.ready,
                    "last_disconnect_code": link.reason,
                }
                for side, link in controller.connections.items()
            },
            gap_id=controller.gap_id,
            received_per_second=(stats["received"] - last_stats["received"]) / duration,
            written_per_second=(stats["written"] - last_stats["written"]) / duration,
            uncommitted_ticks_upper_bound=max(
                0, stats["received"] - stats["written"] - stats["dropped"]
            ),
            cpu_percent=process.cpu_percent(),
            rss_bytes=process.memory_info().rss,
            disk_free_bytes=free,
            disk_low=below_warn,
            disk_below_minimum=below_minimum,
        )
        write_json(paths.state / "status.json", result)
        last_stats, last_clock = stats, now
        if check_disk and below_minimum:
            raise OSError("disk minimum free space reached")

    error = None
    future = None
    job_day = None
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="daily-report") as reports:
        writer.start()
        try:
            sample("starting")
            gateway.start()
            while not stop.is_set():
                _drain_controls(controls, controller)
                if writer.error:
                    raise writer.error
                now = monotonic()
                controller.pump(now)
                if now - last_sample >= HEARTBEAT_SECONDS:
                    request = _load_status(stop_request)
                    if request and request.get("run_id") == run_id:
                        break
                    sample("running")
                    last_sample = now
                    if future and future.done():
                        exc = future.exception()
                        if exc:
                            journal("report_failed", error_type=type(exc).__name__)
                            LOG.error(
                                "report_failed",
                                extra={
                                    "detail": {
                                        "error_type": type(exc).__name__,
                                    }
                                },
                            )
                            dirty.add(job_day)
                        future = None
                    eligible = dirty - {controller.day}
                    if not future and eligible:
                        job_day = min(eligible)
                        dirty.remove(job_day)
                        future = reports.submit(
                            report, paths.data, job_day, scratch=paths.state / "duckdb-temp"
                        )
                intake.changed.wait(0.05)
                intake.changed.clear()
        except Exception as exc:
            error = exc
        finally:
            with intake.lock:
                intake.accepting = False
            try:
                _drain_controls(controls, controller, controls.qsize())
            except Exception as exc:
                error = error or exc
            if controller.snapshot and writer.is_alive():
                while writer.is_alive():
                    try:
                        intake.queue.put(controller.snapshot, timeout=0.2)
                        break
                    except Full:
                        pass
            writer.drain()
            error = error or writer.error
            # Leave an open disconnection in the journal until the next launch bounds it.
            try:
                sample("failed" if error else "stopped", clean=not error, check_disk=False)
            except OSError as exc:
                error = error or exc
                LOG.error(
                    "status_persistence_failed",
                    extra={
                        "detail": {
                            "error_type": type(exc).__name__,
                        }
                    },
                )
            journal(
                "process_stopped",
                clean=not error,
                unpublished_ticks_upper_bound=max(
                    0, intake.received - intake.written - intake.dropped
                ),
                error_type=type(error).__name__ if error else None,
            )
            if not error:
                days = dirty | ({job_day} if future and future.exception() else set())
                for day in sorted(days):
                    try:
                        report(paths.data, day, scratch=paths.state / "duckdb-temp")
                    except Exception as exc:
                        journal("report_failed", trading_date=day, error_type=type(exc).__name__)
                        LOG.error(
                            "report_failed",
                            extra={
                                "detail": {
                                    "trading_date": day,
                                    "error_type": type(exc).__name__,
                                }
                            },
                        )
    if error:
        raise error
