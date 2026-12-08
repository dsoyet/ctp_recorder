import json
import subprocess
import sys
from dataclasses import replace
from importlib.util import find_spec
from threading import Event
from time import time_ns

import pytest

from ctp_recorder.config import Config, Discovery, Paths, Storage
from ctp_recorder.reporting import list_instruments
from ctp_recorder.service import Controller, run
from ctp_recorder.storage import Intake
from ctp_recorder.subscriptions import Subscriptions

DAY = "20261207"
FUTURE = {
    "InstrumentID": "m2701",
    "ExchangeID": "DCE",
    "ProductID": "m",
    "ProductClass": "1",
    "ExpireDate": "20270112",
}
OPTION = dict(FUTURE, InstrumentID="m2701-C-3000", ProductClass="2")
OTHER = dict(FUTURE, InstrumentID="native", ProductClass="8")


def _config(tmp_path):
    return Config(
        Paths(tmp_path / "data", tmp_path / "state", tmp_path / "log"),
        Storage(batch_rows=5, min_free_gib=0, warn_free_gib=0),
        Discovery(subscribe_interval_ms=10, retry_seconds=1),
    )


def test_initial_discovery_refresh_expiry_and_md_reconnect(tmp_path):
    calls = []

    class Front:
        def login(self, side, reqid):
            calls.append(("login", side, reqid))
            return 0

        def query(self, reqid):
            calls.append(("query", reqid))
            return 0

        def session_day(self, side):
            return DAY

        def subscribe(self, subscribe, symbol):
            calls.append(("subscribe", subscribe, symbol))
            return 0

    events = []
    config = _config(tmp_path)
    intake = Intake(50, "run")
    controller = Controller(config, intake, Front(), lambda name, **kw: events.append((name, kw)))
    for side in ("md", "td"):
        controller.handle(("front", 1, side, True, 0), 1)
    controller.pump(1)
    for _, side, rid in calls[:2]:
        controller.handle(("login", 2, side, rid, 0, DAY), 2)
    controller.pump(2)
    qid = controller.query.reqid
    expired = dict(FUTURE, InstrumentID="m2601", ExpireDate="20261115")
    for i, data in enumerate((FUTURE, OPTION, OTHER, expired)):
        controller.handle(("instrument", 3, qid, 0, i == 3, data), 3)
    controller.pump(3)
    assert len(controller.catalogue) == 4
    assert controller.subscriptions.desired == {"m2701", "m2701-C-3000", "native"}
    assert intake.queue.get_nowait()[1][2][-1] == expired
    controller.handle(("ack", 4, True, "m2701-C-3000", 0), 4)
    assert controller.subscriptions.snapshot(set())["awaiting_first_tick"] == 1

    controller.handle(("front", 5, "md", False, 4097), 5)
    controller.handle(("front", 8, "md", True, 0), 8)
    controller.pump(8)
    controller.handle(("login", 9, "td", 0, 63, DAY), 9)
    controller.handle(("login", 9, "md", 0, 0, DAY), 9)
    assert controller.connections["md"].ready
    assert controller.connections["td"].ready
    cursor = len(calls)
    controller.pump(9)
    assert set(calls[cursor:]) == {
        ("subscribe", True, symbol) for symbol in controller.subscriptions.desired
    }
    assert any(name == "md_gap_close" and item["at"] == 9 for name, item in events)

    controller.pump(1000)
    qid = controller.query.reqid
    new = dict(FUTURE, InstrumentID="m2703")
    controller.handle(("instrument", 10, qid, 0, False, new), 1000)
    controller.handle(("instrument", 11, qid, 0, True, FUTURE), 1000)
    controller.pump(1001)
    assert ("subscribe", False, "m2701-C-3000") in calls
    assert ("subscribe", True, "m2703") in calls


def test_partial_query_preserves_catalogue(tmp_path):
    config = _config(tmp_path)
    controller = Controller(config, Intake(50, "run"), None, lambda *_a, **_kw: None)
    from ctp_recorder.service import Query

    controller.catalogue = {("DCE", "m2701"): FUTURE}
    controller.query = Query(10, 4, "2026-12-07")
    controller.handle(("instrument", 2, 10, 0, False, OPTION), 2)
    controller.handle(("instrument", 3, 10, 17, True, {}), 3)
    assert controller.catalogue == {("DCE", "m2701"): FUTURE}
    assert controller.query is None and controller.next_query == 4


def test_retry_uses_ctp_acks_and_never_tick_silence():
    state = Subscriptions(
        Discovery(
            subscribe_batch=1,
            subscribe_interval_ms=10,
            max_attempts=2,
            retry_seconds=1,
            ack_timeout_seconds=2,
        )
    )
    state.replace({"hot", "quiet"})
    state.pump(1, lambda *_: -2)
    state.pump(1.1, lambda *_: 0)
    state.acknowledge(True, "quiet", 0, 1.2)
    state.pump(2.1, lambda *_: 0)
    state.pump(4.2, lambda *_: pytest.fail("Timeout is tracked independently of retry"))
    result = state.snapshot({"hot"})
    assert result["acknowledged"] == result["awaiting_first_tick"] == result["failed"] == 1
    assert result["instruments"]["hot"]["error"] == "ack_timeout"


def test_service_stops_flushes_and_writes_status_and_report(tmp_path):
    stop = Event()
    config = _config(tmp_path)

    def factory(_config, intake, notify):
        class Gateway:
            def start(self):
                self.notify("front", "md", True, 0)
                self.notify("front", "td", True, 0)

            def notify(self, name, *payload):
                notify((name, time_ns(), *payload))

            def login(self, side, reqid):
                self.notify("login", side, reqid, 0, DAY)
                return 0

            def query(self, reqid):
                self.notify("instrument", reqid, 0, False, FUTURE)
                self.notify("instrument", reqid, 0, True, OPTION)
                return 0

            def session_day(self, side):
                return DAY

            def subscribe(self, subscribe, symbol):
                self.notify("ack", subscribe, symbol, 0)
                if symbol == FUTURE["InstrumentID"]:
                    for _ in range(7):
                        intake.tick(
                            dict(
                                InstrumentID=symbol,
                                TradingDay=DAY,
                                ExchangeID="DCE",
                                UpdateTime="09:00:01",
                                UpdateMillisec=0,
                            ),
                            time_ns(),
                        )
                stop.set()
                return 0

            def close(self):
                pass

        return Gateway()

    run(config, stop, gateway_factory=factory)
    state = json.loads((config.paths.state / "status.json").read_text())
    assert state["clean_shutdown"] and state["received"] == state["written"] == 7
    assert state["subscriptions"]["acknowledged"] == 2
    assert state["subscriptions"]["awaiting_first_tick"] == 1
    data = config.paths.data
    assert len(list_instruments(data / "raw" / "ctp", "2026-12-07", state=config.paths.state)) == 2
    assert (data / "reports" / "2026-12-07.json").exists()


def test_official_gateway_initializes_without_qt_or_live_credentials(tmp_path):
    if find_spec("vnpy_ctp") is None:
        pytest.skip("native CTP extra is not installed")
    child = """
import os, socket, sys, time
from pathlib import Path
from ctp_recorder.config import Config, Ctp, Paths
from ctp_recorder.gateway import open_gateway
from ctp_recorder.storage import Intake
root = Path(sys.argv[1])
os.environ.update(CTP_USER_ID="fake", CTP_PASSWORD="fake")
with socket.socket() as front:
    front.bind(("127.0.0.1", 0))
    front.listen()
    url = f"tcp://127.0.0.1:{front.getsockname()[1]}"
    config = Config(Paths(root / "data", root / "state", root / "log"),
                    ctp=Ctp(md_front=url, td_front=url, broker_id="9999", production=False))
    gateway = open_gateway(config, Intake(10, "run"), lambda event: None)
    from vnpy.trader import utility
    assert utility.TEMP_DIR == root / "state" / "vnpy" / ".vntrader"
    gateway.start()
    time.sleep(0.3)
    gateway.close()
assert "vnpy.trader.ui" not in sys.modules
"""
    subprocess.run([sys.executable, "-c", child, str(tmp_path)], timeout=20, check=True)
    assert (tmp_path / "state" / "ctp" / "md").is_dir()


def test_service_rejects_disk_minimum_and_writes_failure_state(tmp_path):
    config = _config(tmp_path)
    config = replace(config, storage=Storage(min_free_gib=10**6, warn_free_gib=10**6))

    class NeverStart:
        def start(self):
            pytest.fail("Insufficient disk space must be detected before starting the gateway")

        def close(self):
            pass

    with pytest.raises(OSError, match="disk minimum"):
        run(config, Event(), gateway_factory=lambda *_: NeverStart())
    status = json.loads((config.paths.state / "status.json").read_text())
    assert status["state"] == "failed" and status["disk_below_minimum"]
