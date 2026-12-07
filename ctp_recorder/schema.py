"""Versioned raw CTP schemas and derived tick fields."""

import json
import math
import re
import sys
from datetime import UTC, date, datetime, time, timedelta
from urllib.parse import quote
from zoneinfo import ZoneInfo

import pyarrow as pa

CHINA = ZoneInfo("Asia/Shanghai")
SCHEMA_VERSION = "1"
PRICE_MAX = sys.float_info.max
RAW_STRINGS = (
    "TradingDay",
    "ActionDay",
    "UpdateTime",
    "InstrumentID",
    "ExchangeID",
    "ExchangeInstID",
    "reserve1",
    "reserve2",
)
RAW_FLOATS = (
    "LastPrice",
    "PreSettlementPrice",
    "PreClosePrice",
    "PreOpenInterest",
    "OpenPrice",
    "HighestPrice",
    "LowestPrice",
    "Turnover",
    "OpenInterest",
    "ClosePrice",
    "SettlementPrice",
    "UpperLimitPrice",
    "LowerLimitPrice",
    "PreDelta",
    "CurrDelta",
    "AveragePrice",
    "BandingUpperPrice",
    "BandingLowerPrice",
    *(f"{side}Price{n}" for side in ("Bid", "Ask") for n in range(1, 6)),
)
BOOK_VOLUMES = tuple(f"{side}Volume{n}" for side in ("Bid", "Ask") for n in range(1, 6))
RAW_INTS = ("UpdateMillisec", "Volume", *BOOK_VOLUMES)
STATUS_STRINGS = (
    "ExchangeID",
    "ExchangeInstID",
    "InstrumentID",
    "InstrumentStatus",
    "EnterTime",
    "EnterReason",
    "SettlementGroupID",
    "reserve1",
    "reserve2",
)
META_STRINGS = (
    "InstrumentID",
    "ExchangeID",
    "ExchangeInstID",
    "ProductID",
    "InstrumentName",
    "ProductClass",
    "CreateDate",
    "OpenDate",
    "ExpireDate",
    "StartDelivDate",
    "EndDelivDate",
    "InstLifePhase",
    "PositionType",
    "PositionDateType",
    "MaxMarginSideAlgorithm",
    "UnderlyingInstrID",
    "OptionsType",
    "CombinationType",
    "reserve1",
    "reserve2",
    "reserve3",
    "reserve4",
)
META_INTS = (
    "DeliveryYear",
    "DeliveryMonth",
    "MaxMarketOrderVolume",
    "MinMarketOrderVolume",
    "MaxLimitOrderVolume",
    "MinLimitOrderVolume",
    "VolumeMultiple",
    "IsTrading",
)
META_FLOATS = (
    "PriceTick",
    "LongMarginRatio",
    "ShortMarginRatio",
    "StrikePrice",
    "UnderlyingMultiple",
)


def _raw_fields(strings, ints, floats=()):
    return (
        [(key, pa.string()) for key in strings]
        + [(key, pa.int64()) for key in ints]
        + [(key, pa.float64()) for key in floats]
    )


def _schema(kind, fields):
    return pa.schema(
        fields,
        metadata={
            b"ctp_recorder.schema_version": SCHEMA_VERSION.encode(),
            b"ctp_recorder.kind": kind.encode(),
        },
    )


INGEST_FIELDS = [
    ("receive_ns", pa.int64()),
    ("receive_seq", pa.uint64()),
    ("run_id", pa.string()),
]
TICK = _schema(
    "ticks",
    _raw_fields(RAW_STRINGS, RAW_INTS, RAW_FLOATS)
    + INGEST_FIELDS
    + [
        ("resolved_exchange", pa.string()),
        ("product_id", pa.string()),
        ("vt_symbol", pa.string()),
        ("market_ts", pa.timestamp("ms", tz="Asia/Shanghai")),
        ("market_date_source", pa.string()),
        ("trading_date_source", pa.string()),
        ("valid_bid_levels", pa.uint8()),
        ("valid_ask_levels", pa.uint8()),
        ("invalid_fields", pa.list_(pa.field("element", pa.string()))),
        ("extra_raw_json", pa.large_string()),
    ],
)
INSTRUMENT = _schema(
    "instruments",
    _raw_fields(META_STRINGS, META_INTS, META_FLOATS)
    + [
        ("snapshot_ns", pa.int64()),
        ("run_id", pa.string()),
        ("extra_raw_json", pa.large_string()),
    ],
)
STATUS = _schema(
    "instrument_status",
    _raw_fields(STATUS_STRINGS, ("TradingSegmentSN",))
    + INGEST_FIELDS
    + [("extra_raw_json", pa.large_string())],
)
SCHEMAS = {"ticks": TICK, "instruments": INSTRUMENT, "instrument_status": STATUS}
TICK_KEYS = frozenset(RAW_STRINGS + RAW_INTS + RAW_FLOATS)


def trading_date(value):
    if isinstance(value, str) and re.fullmatch(r"[0-9]{8}", value, re.ASCII):
        try:
            return date.fromisoformat(value).isoformat()
        except ValueError:
            pass
    return None


def _market_time(raw, local, exchange):
    clock = raw.get("UpdateTime")
    millis = raw.get("UpdateMillisec")
    match = (
        re.fullmatch(r"(\d{2}):(\d{2}):(\d{2})", clock, re.ASCII)
        if isinstance(clock, str)
        else None
    )
    invalid = []
    if not match or not (int(match[1]) < 24 and int(match[2]) < 60 and int(match[3]) < 60):
        invalid.append("UpdateTime")
    if not isinstance(millis, int) or not 0 <= millis <= 999:
        invalid.append("UpdateMillisec")
    if invalid:
        return None, "invalid", invalid
    tick_time = time(*(int(n) for n in match.groups()), microsecond=millis * 1000)
    action_day = trading_date(raw.get("ActionDay"))
    if action_day and exchange != "DCE":
        from_action = datetime.combine(date.fromisoformat(action_day), tick_time, CHINA)
        if abs(from_action - local) <= timedelta(hours=12):
            return from_action, "action_day", []
    local_candidate = datetime.combine(local.date(), tick_time, CHINA)
    nearest = min(
        (local_candidate + timedelta(days=n) for n in (0, -1, 1)),
        key=lambda candidate: abs(candidate - local),
    )
    return (
        nearest,
        "receive_nearest",
        ["ActionDay"]
        if not action_day or (exchange != "DCE" and action_day != nearest.date().isoformat())
        else [],
    )


def _bad_float(value):
    return not math.isfinite(value) or abs(value) == PRICE_MAX


def normalize(raw, receive_ns, seq, run_id, instrument, session_date):
    exchange = raw.get("ExchangeID") or instrument.get("ExchangeID") or "_unknown"
    symbol = raw.get("InstrumentID") or ""
    product = instrument.get("ProductID") or "_unknown"
    day = trading_date(raw.get("TradingDay"))
    local = datetime.fromtimestamp(receive_ns // 1_000_000_000, UTC).astimezone(CHINA)
    timestamp, time_source, invalid = _market_time(raw, local, exchange)
    if day is None:
        invalid.append("TradingDay")
    if not symbol:
        invalid.append("InstrumentID")
    if exchange == "_unknown":
        invalid.append("ExchangeID")
    invalid.extend(
        name for name in RAW_FLOATS if raw.get(name) is not None and _bad_float(raw[name])
    )
    invalid.extend(
        name
        for name in ("Volume", *BOOK_VOLUMES)
        if raw.get(name) is not None and not 0 <= raw[name] < 2**31 - 1
    )
    invalid_set = set(invalid)
    levels = {
        f"valid_{side.lower()}_levels": sum(
            raw.get(f"{side}Price{n}") not in (None, 0)
            and (raw.get(f"{side}Volume{n}") or 0) > 0
            and f"{side}Price{n}" not in invalid_set
            and f"{side}Volume{n}" not in invalid_set
            for n in range(1, 6)
        )
        for side in ("Bid", "Ask")
    }
    extra = raw.keys() - TICK_KEYS
    row = raw.copy()
    row.update(
        receive_ns=receive_ns,
        receive_seq=seq,
        run_id=run_id,
        resolved_exchange=exchange,
        product_id=product,
        vt_symbol=f"{symbol}.{exchange}" if symbol else None,
        market_ts=timestamp,
        market_date_source=time_source,
        trading_date_source="tick" if day else "session" if session_date else "unknown",
        invalid_fields=invalid,
        extra_raw_json=json.dumps({key: raw[key] for key in sorted(extra)}, ensure_ascii=False)
        if extra
        else None,
        **levels,
    )
    return (exchange, day or session_date or "_unknown"), row


def archive_row(raw, schema, **derived):
    extra = raw.keys() - set(schema.names)
    return {
        **raw,
        **derived,
        "extra_raw_json": json.dumps({key: raw[key] for key in sorted(extra)}, ensure_ascii=False)
        if extra
        else None,
    }


def partition_value(value):
    return quote(value, safe="-_")
