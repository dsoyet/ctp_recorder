"""Adapt the official vnpy_ctp Gateway's MD/TD APIs to read-only recording."""

import faulthandler
import os
from time import time_ns

CONTROL_EVENT = "ctpRecorderControl"


def open_gateway(config, intake, receive_control):
    # vn.py chooses its utility directory at import time using the current directory.
    workdir = (config.paths.state / "vnpy").resolve()
    (workdir / ".vntrader").mkdir(parents=True, exist_ok=True)
    previous = os.getcwd()
    try:
        os.chdir(workdir)
        from vnpy.event import Event, EventEngine
        from vnpy.trader import utility

        # Embedded callers may already have imported vn.py for another runtime.
        utility.TRADER_DIR = workdir
        utility.TEMP_DIR = utility.TRADER_DIR / ".vntrader"
        from vnpy_ctp.gateway.ctp_gateway import CtpMdApi, CtpTdApi
    finally:
        os.chdir(previous)

    user, password, auth = config.ctp.credentials()
    ctp = config.ctp
    engine = EventEngine()
    engine.register(CONTROL_EVENT, lambda event: receive_control(event.data))

    def put(name, *payload):
        engine.put(Event(CONTROL_EVENT, (name, time_ns(), *payload)))

    class RecorderMd(CtpMdApi):
        def onFrontConnected(self):
            put("front", "md", True, 0)

        def onFrontDisconnected(self, reason):
            put("front", "md", False, reason)

        def onRspUserLogin(self, data, error, reqid, last):
            put("login", "md", reqid, error.get("ErrorID", 0), data.get("TradingDay"))

        def onRspError(self, error, reqid, last):
            put("error", "md", reqid, error.get("ErrorID", 0))

        def onRspSubMarketData(self, data, error, reqid, last):
            put("ack", True, data.get("InstrumentID"), error.get("ErrorID", 0))

        def onRspUnSubMarketData(self, data, error, reqid, last):
            put("ack", False, data.get("InstrumentID"), error.get("ErrorID", 0))

        def onRtnDepthMarketData(self, data):
            received = time_ns()
            intake.tick(data, received)

    class RecorderTd(CtpTdApi):
        def onFrontConnected(self):
            put("front", "td", True, 0)

        def onFrontDisconnected(self, reason):
            put("front", "td", False, reason)

        def onRspAuthenticate(self, data, error, reqid, last):
            put("auth", reqid, error.get("ErrorID", 0))

        def onRspUserLogin(self, data, error, reqid, last):
            # The stock Gateway confirms settlement here. Only login and queries are needed.
            put("login", "td", reqid, error.get("ErrorID", 0), data.get("TradingDay"))

        def onRspQryInstrument(self, data, error, reqid, last):
            put("instrument", reqid, error.get("ErrorID", 0), last, data)

        def onRtnInstrumentStatus(self, data):
            received = time_ns()
            intake.capture_status(data, received, intake.session_date or "_unknown")

        def onRspError(self, error, reqid, last):
            put("error", "td", reqid, error.get("ErrorID", 0))

    class GatewayAdapter:
        gateway_name = "CTP"

        def __init__(self):
            self._md = RecorderMd(self)
            self._td = RecorderTd(self)
            self._engine_started = False

        def start(self):
            engine.start()
            self._engine_started = True
            for api, name, front in (
                (self._td, "td", ctp.td_front),
                (self._md, "md", ctp.md_front),
            ):
                flow = config.paths.state / "ctp" / name
                flow.mkdir(parents=True, exist_ok=True)
                api_path = (str(flow.resolve()) + os.sep).encode("gbk")
                if name == "md":
                    api.createFtdcMdApi(api_path, ctp.production)
                else:
                    api.createFtdcTraderApi(api_path, ctp.production)
                    api.subscribePublicTopic(2)
                api.connect_status = True
                api.registerFront(front)
                api.init()

        def authenticate(self, reqid):
            return self._td.reqAuthenticate(
                dict(
                    UserID=user,
                    BrokerID=ctp.broker_id,
                    AuthCode=auth,
                    AppID=ctp.app_id,
                    UserProductInfo=ctp.product_info,
                ),
                reqid,
            )

        def login(self, side, reqid):
            api = self._md if side == "md" else self._td
            return api.reqUserLogin(
                dict(
                    UserID=user,
                    BrokerID=ctp.broker_id,
                    Password=password,
                    UserProductInfo=ctp.product_info,
                ),
                reqid,
            )

        def query(self, reqid):
            return self._td.reqQryInstrument({}, reqid)

        def session_day(self, side):
            return (self._md if side == "md" else self._td).getTradingDay()

        def subscribe(self, subscribe, symbol):
            if subscribe:
                return self._md.subscribeMarketData(symbol)
            return self._md.unSubscribeMarketData(symbol)

        def close(self):
            if not self._engine_started:
                return
            engine.stop()
            # The pinned native SDK may wait for its callback thread while holding the GIL.
            # The service calls this only after draining and persisting application state.
            faulthandler.dump_traceback_later(15, exit=True)
            try:
                try:
                    self._md.close()
                finally:
                    self._td.close()
            finally:
                faulthandler.cancel_dump_traceback_later()

    return GatewayAdapter()
