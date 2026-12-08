"""Headless service and offline commands."""

import argparse
import json
import logging
import math
import os
import signal
import sys
import tomllib
from datetime import UTC, date, datetime
from dataclasses import replace
from logging.handlers import RotatingFileHandler
from pathlib import Path
from threading import Event
from time import time_ns

from .config import default_config, load
from .reporting import dates, inspect, list_instruments, report
from .storage import write_json

LOG = logging.getLogger("ctp_recorder")


class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps(
            dict(
                time=datetime.now(UTC).isoformat(),
                level=record.levelname,
                event=record.getMessage(),
                **getattr(record, "detail", {}),
            ),
            ensure_ascii=False,
        )


def configure_logging(path):
    path.mkdir(parents=True, exist_ok=True)
    handlers = (
        logging.StreamHandler(),
        RotatingFileHandler(
            path / "recorder.jsonl", maxBytes=20 * 2**20, backupCount=5, encoding="utf-8"
        ),
    )
    for handler in handlers:
        handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=list(handlers), force=True)


def _day_argument(value):
    if value == "_unknown":
        return value
    try:
        result = date.fromisoformat(value).isoformat()
    except ValueError as exc:
        raise argparse.ArgumentTypeError("Use YYYY-MM-DD or _unknown") from exc
    if result != value:
        raise argparse.ArgumentTypeError("Use YYYY-MM-DD or _unknown")
    return result


def _safe_json(value):
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, dict):
        return {key: _safe_json(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_safe_json(item) for item in value]
    return value


def _print(data):
    print(json.dumps(_safe_json(data), ensure_ascii=True, default=str, allow_nan=False))


def _load_connection(config):
    fields = ("md_front", "td_front", "broker_id", "app_id", "product_info", "production")
    secrets = {
        "user": config.ctp.user_env,
        "password": config.ctp.password_env,
        "auth_code": config.ctp.auth_env,
    }
    values = json.load(sys.stdin)
    if (
        not isinstance(values, dict)
        or set(values) != set(fields) | set(secrets)
        or type(values["production"]) is not bool
        or any(type(values[key]) is not str for key in set(values) - {"production"})
    ):
        raise ValueError("Invalid encrypted CTP connection configuration")
    ctp = replace(config.ctp, **{key: values[key] for key in fields})
    ctp.validate()
    for key, variable in secrets.items():
        os.environ[variable] = values[key]
    return replace(config, ctp=ctp)


def main(argv=None):
    parser = argparse.ArgumentParser(prog="ctp-recorder")
    parser.add_argument("--config", type=Path, help="TOML config path")
    commands = parser.add_subparsers(dest="command", required=True)
    start = commands.add_parser("run", help="Start the recorder")
    validate = commands.add_parser("validate-config", help="Validate configuration")
    validate.add_argument("--check-credentials", action="store_true")
    for command in (start, validate):
        command.add_argument("--connection-stdin", action="store_true", help=argparse.SUPPRESS)
    commands.add_parser("request-stop", help="Request a graceful stop of the current recorder")
    status = commands.add_parser("status", help="Read the last recorder heartbeat")
    status.add_argument("--subscriptions", action="store_true", help="Include per-symbol state")
    for command in ("list-instruments", "inspect-data", "report"):
        sub = commands.add_parser(command)
        sub.add_argument("--date", type=_day_argument)
    args = parser.parse_args(argv)
    explicit = args.config is not None
    config_path = args.config or default_config()
    try:
        config = load(
            config_path,
            missing_ok=not explicit
            and args.command
            not in (
                "run",
                "validate-config",
            ),
        )
        if getattr(args, "connection_stdin", False):
            try:
                config = _load_connection(config)
            except (ValueError, UnicodeError):
                raise ValueError("Invalid encrypted CTP connection configuration") from None
        if args.command in {"run", "validate-config"}:
            config.ctp.validate()
        if args.command == "run" or (args.command == "validate-config" and args.check_credentials):
            config.ctp.credentials()
    except OSError as exc:
        print(f"Cannot read configuration: {type(exc).__name__}", file=sys.stderr)
        return 2
    except ValueError as exc:
        # TOML errors can include source text, particularly on newer Python builds.
        message = (
            "Invalid TOML configuration" if isinstance(exc, tomllib.TOMLDecodeError) else str(exc)
        )
        print(message, file=sys.stderr)
        return 2

    raw = config.paths.data / "raw" / "ctp"
    try:
        if args.command == "run":
            from .service import run

            configure_logging(config.paths.log)
            stop = Event()

            def terminate(_signum, _frame):
                stop.set()

            signals = [signal.SIGINT, signal.SIGTERM]
            if hasattr(signal, "SIGBREAK"):
                signals.append(signal.SIGBREAK)
            old_handlers = {kind: signal.signal(kind, terminate) for kind in signals}
            try:
                run(config, stop)
            finally:
                for kind, handler in old_handlers.items():
                    signal.signal(kind, handler)
        elif args.command == "request-stop":
            state_path = config.paths.state / "status.json"
            if state_path.is_file():
                state = json.loads(state_path.read_text(encoding="utf-8"))
                if state["state"] in {"running", "starting"}:
                    write_json(state_path.with_name("stop-request.json"), {"run_id": state["run_id"]})
        elif args.command == "validate-config":
            _print(dict(valid=True, paths=vars(config.paths)))
        elif args.command == "status":
            state_path = config.paths.state / "status.json"
            if not state_path.exists():
                _print({"state": "unavailable"})
                return 1
            state = json.loads(state_path.read_text(encoding="utf-8"))
            state["heartbeat_age_seconds"] = max(0, (time_ns() - state["sample_ns"]) / 1e9)
            state["stale"] = (
                state["state"] in {"running", "starting"} and state["heartbeat_age_seconds"] > 10
            )
            if args.subscriptions:
                details = json.loads(
                    (state_path.parent / "subscriptions.json").read_text(encoding="utf-8")
                )
                if details["run_id"] == state["run_id"]:
                    state["instrument_subscriptions"] = details["instruments"]
            _print(state)
        elif args.command == "list-instruments":
            known = dates(raw, "instruments") - {"_unknown"}
            _print(list_instruments(raw, args.date or max(known, default="_unknown"),
                                    state=config.paths.state))
        elif args.command == "inspect-data":
            _print(inspect(raw, args.date, state=config.paths.state))
        elif args.command == "report":
            known = (dates(raw) | dates(raw, "instruments")) - {"_unknown"}
            day = args.date or max(known, default="_unknown")
            _print(report(config.paths.data, day, state=config.paths.state))
    except Exception as exc:
        if args.command == "run":
            LOG.error("recorder_failed", extra={"detail": {"error_type": type(exc).__name__}})
        else:
            print(f"{args.command} failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
