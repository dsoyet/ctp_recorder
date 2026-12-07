"""Configuration, platform directories and environment-only credentials."""

import os
import re
import sys
import tomllib
from dataclasses import dataclass, fields
from pathlib import Path
from urllib.parse import urlsplit

from platformdirs import PlatformDirs

APP = "ctp-recorder"
EXCHANGES = ("SHFE", "DCE", "CZCE", "CFFEX", "GFEX", "INE")


def _xdg_home(category, fallback):
    path = Path(os.environ.get(f"XDG_{category}_HOME", ""))
    return path if path.is_absolute() else Path.home() / fallback


def default_config():
    if sys.platform.startswith("linux"):
        return _xdg_home("CONFIG", ".config") / APP / "config.toml"
    return PlatformDirs(APP, appauthor=False, roaming=True).user_config_path / "config.toml"


@dataclass(frozen=True)
class Paths:
    data: Path
    state: Path
    log: Path


def default_paths():
    if sys.platform.startswith("linux"):
        state = _xdg_home("STATE", ".local/state") / APP
        return Paths(_xdg_home("DATA", ".local/share") / APP / "market-data", state, state / "log")
    dirs = PlatformDirs(APP, appauthor=False, roaming=False)
    return Paths(
        dirs.user_data_path / "market-data", dirs.user_state_path / "State", dirs.user_log_path
    )


@dataclass(frozen=True)
class Storage:
    queue_capacity: int = 100_000
    batch_rows: int = 50_000
    flush_seconds: int = 30
    zstd_level: int = 3
    warn_free_gib: int = 100
    min_free_gib: int = 20


@dataclass(frozen=True)
class Discovery:
    exchanges: tuple[str, ...] = ()
    products: tuple[str, ...] = ()
    refresh_seconds: int = 900
    query_timeout_seconds: int = 90
    subscribe_batch: int = 100
    subscribe_interval_ms: int = 200
    ack_timeout_seconds: int = 15
    retry_seconds: int = 5
    max_attempts: int = 5


@dataclass(frozen=True)
class Ctp:
    md_front: str = ""
    td_front: str = ""
    broker_id: str = ""
    app_id: str = ""
    product_info: str = ""
    production: bool = True
    user_env: str = "CTP_USER_ID"
    password_env: str = "CTP_PASSWORD"
    auth_env: str = "CTP_AUTH_CODE"

    def credentials(self):
        missing = []
        values = {}
        for name, required in (
            (self.user_env, True),
            (self.password_env, True),
            (self.auth_env, bool(self.app_id)),
        ):
            values[name] = os.environ.get(name, "")
            if required and not values[name]:
                missing.append(name)
        if missing:
            raise ValueError("Missing credential environment variables: " + ", ".join(missing))
        return values[self.user_env], values[self.password_env], values[self.auth_env]

    def validate(self):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,10}", self.broker_id):
            raise ValueError("ctp.broker_id must be a nonempty ASCII ID of up to 10 characters")
        for key in ("md_front", "td_front"):
            message = f"ctp.{key} must be a tcp:// or ssl:// host and port"
            try:
                address = urlsplit(getattr(self, key))
                port = address.port
            except ValueError:
                raise ValueError(message) from None
            if (
                address.scheme not in {"tcp", "ssl"}
                or not address.hostname
                or not port
                or address.username is not None
                or address.password
                or address.path
                or address.query
                or address.fragment
            ):
                raise ValueError(message)
        names = (self.user_env, self.password_env, self.auth_env)
        if len(set(names)) != 3 or any(
            not re.fullmatch(r"[A-Za-z_]\w*", n, re.ASCII) for n in names
        ):
            raise ValueError("CTP credential variable names must be distinct environment names")


@dataclass(frozen=True)
class Config:
    paths: Paths
    storage: Storage = Storage()
    discovery: Discovery = Discovery()
    ctp: Ctp = Ctp()


def _section(document, name, klass):
    settings = document.get(name, {})
    defaults = klass()
    if not isinstance(settings, dict) or set(settings) - {f.name for f in fields(klass)}:
        raise ValueError(f"Invalid or unknown [{name}] setting")
    for key, value in settings.items():
        expected = type(getattr(defaults, key))
        if (
            expected is tuple
            and type(value) is list
            and all(isinstance(x, str) and x.strip() for x in value)
        ):
            settings[key] = tuple(value)
            continue
        if type(value) is not expected:
            raise ValueError(f"Invalid type for {name}.{key}")
    return klass(**settings)


def load(path: Path, *, missing_ok=False):
    if path.exists() or not missing_ok:
        with path.open("rb") as source:
            doc = tomllib.load(source)
    else:
        doc = {}
    raw_paths = doc.get("paths", {})
    if (
        set(doc) - {"paths", "storage", "discovery", "ctp"}
        or not isinstance(raw_paths, dict)
        or set(raw_paths) - {"data", "state", "log"}
    ):
        raise ValueError("Unknown configuration section or path")
    if any(not isinstance(value, str) or not value.strip() for value in raw_paths.values()):
        raise ValueError("Configured paths must be nonempty strings")
    defaults = default_paths()
    paths = Paths(
        **{
            field.name: (path.resolve().parent / Path(raw_paths[field.name]).expanduser()).resolve()
            if field.name in raw_paths
            else getattr(defaults, field.name)
            for field in fields(Paths)
        }
    )
    storage = _section(doc, "storage", Storage)
    discovery = _section(doc, "discovery", Discovery)
    ctp = _section(doc, "ctp", Ctp)
    if (
        min(storage.queue_capacity, storage.batch_rows, storage.flush_seconds) < 1
        or not 1 <= storage.zstd_level <= 22
        or not storage.warn_free_gib >= storage.min_free_gib >= 0
    ):
        raise ValueError("Invalid storage batch, compression or disk thresholds")
    if any(
        getattr(discovery, field.name) < 1
        for field in fields(Discovery)
        if field.name not in {"exchanges", "products"}
    ):
        raise ValueError("Discovery limits and intervals must be positive")
    if set(discovery.exchanges) - set(EXCHANGES):
        raise ValueError("Unknown exchange in discovery.exchanges")
    return Config(paths, storage, discovery, ctp)
