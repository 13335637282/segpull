"""Configuration object, config-file loading and environment overrides.

Precedence (highest first): explicit keyword arguments > environment variables >
configuration file > built-in defaults.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
import threading
import warnings
from dataclasses import dataclass, field, fields, replace
from pathlib import Path
from typing import Any, Callable, Dict, Mapping, Optional

try:  # Python 3.11+
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - only for old interpreters
    tomllib: Any = None  # type: ignore[assignment]

from .errors import ConfigError, InvalidRateLimitError, SegpullError

DEFAULT_TIMEOUT_MS: int = 3000
DEFAULT_CHUNK_SIZE: int = 4 * 1024 * 1024
DEFAULT_THREADS: int = 8
DEFAULT_MAX_RETRIES: int = 5
DEFAULT_RETRY_LIMIT_PER_MINUTE: int = 30
DEFAULT_MAX_SEGMENTS: int = 2048
DEFAULT_READ_SIZE: int = 64 * 1024
DEFAULT_PROGRESS_INTERVAL: float = 0.1
DEFAULT_SCALE_INTERVAL: float = 1.0
DEFAULT_STATE_FLUSH_INTERVAL: float = 1.0
DEFAULT_REFRESH_INTERVAL: float = 1.0
DEFAULT_LOW_SPEED_TIME: float = 10.0

_SIZE_RE: re.Pattern[str] = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([a-zA-Z]*)\s*$")
_SIZE_UNITS: dict[str, int] = {
    "": 1,
    "b": 1,
    "k": 1024,
    "kb": 1024,
    "kib": 1024,
    "m": 1024**2,
    "mb": 1024**2,
    "mib": 1024**2,
    "g": 1024**3,
    "gb": 1024**3,
    "gib": 1024**3,
    "t": 1024**4,
    "tb": 1024**4,
    "tib": 1024**4,
}
_TRUE: set[str] = {"1", "true", "yes", "on", "y", "t"}
_FALSE: set[str] = {"0", "false", "no", "off", "n", "f"}


def parse_size(value: Any, *, field_name: str = "size") -> int:
    """
    Parse ``1024``, ``"4M"``, ``"1.5 GiB"`` or ``"512KB"`` into bytes.

    Both SI-looking (``KB``) and IEC (``KiB``) suffixes are treated as powers of
    1024, which matches the behaviour of curl's ``--limit-rate`` and most
    download tools.

    Args:
        value (Any): 待解析或格式化的值。English: value to parse or format.
        field_name (str, optional): 配置字段名，用于错误提示。English: configuration field name used in error messages. 默认：``'size'``；default: ``'size'``.
    """

    if isinstance(value, bool):
        raise ConfigError(f"{field_name} must be a byte count, not a boolean")
    if isinstance(value, (int, float)):
        if value < 0:
            raise ConfigError(f"{field_name} must be >= 0")
        return int(value)
    if not isinstance(value, str):
        raise ConfigError(f"{field_name} must be an int or string, got {type(value)!r}")
    match = _SIZE_RE.match(value)
    if not match:
        raise ConfigError(f"cannot parse {field_name}={value!r} (try e.g. '4M', '512KiB')")
    number, unit = match.groups()
    factor = _SIZE_UNITS.get(unit.lower())
    if factor is None:
        raise ConfigError(f"unknown size unit {unit!r} in {field_name}={value!r}")
    result = int(float(number) * factor)
    if result < 0:
        raise ConfigError(f"{field_name} must be >= 0")
    return result


def parse_bool(value: Any, *, field_name: str = "value") -> bool:
    """
    Parse common boolean spellings, raising :class:`ConfigError` otherwise.

    Args:
        value (Any): 待解析或格式化的值。English: value to parse or format.
        field_name (str, optional): 配置字段名，用于错误提示。English: configuration field name used in error messages. 默认：``'value'``；default: ``'value'``.
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in _TRUE:
            return True
        if lowered in _FALSE:
            return False
    raise ConfigError(f"{field_name} must be a boolean, got {value!r}")


@dataclass(frozen=True)
class ThreadContext:
    """Information passed to a custom thread-count rule."""

    url: str
    filename: str
    total_size: int | None
    supports_ranges: bool
    config: "DownloadConfig"


@dataclass(frozen=True)
class ReassignContext:
    """Information passed to a custom reassignment policy."""

    url: str
    filename: str
    total_size: int | None
    downloaded: int
    fraction: float | None
    threads: int
    reason: str
    config: "DownloadConfig"


@dataclass
class DownloadConfig:
    """All tunable knobs for a download.

    The object is mutable for convenience, but :class:`Downloader` copies it per
    task, so changing it after a download has started is safe.
    """

    # Destination / temp files -------------------------------------------------
    dest: Optional[Path] = None
    """Final file path, or a directory. ``None`` means ``download_dir/filename``."""
    download_dir: Path = Path(".")
    """Base directory used when ``dest`` is not given."""
    part_dir: Optional[Path] = None
    """Directory for ``{filename}.part-N`` chunks. Defaults to a hidden per-file dir."""
    overwrite: bool = False
    skip_existing: bool = True

    # Concurrency --------------------------------------------------------------
    threads: int = DEFAULT_THREADS
    thread_mode: str = "fixed"  # fixed | dynamic | custom
    min_threads: int = 1
    max_threads: int = 32
    thread_rule: Optional[Callable[[ThreadContext], int]] = None
    chunk_size: int = DEFAULT_CHUNK_SIZE
    max_segments: int = DEFAULT_MAX_SEGMENTS
    read_size: int = DEFAULT_READ_SIZE

    # Network ------------------------------------------------------------------
    timeout_ms: int = DEFAULT_TIMEOUT_MS
    max_retries: int = DEFAULT_MAX_RETRIES
    retry_limit_per_minute: int = DEFAULT_RETRY_LIMIT_PER_MINUTE
    """Retries allowed per segment in any 60-second window. ``0`` disables the window."""
    retry_backoff: float = 0.5
    retry_backoff_max: float = 30.0
    retry_jitter: float = 0.2
    rate_limit: Optional[int] = None
    """Bytes per second shared by this file's workers. ``None``/``0`` = unlimited."""
    rate_limiter: Optional[Any] = None
    """Optional shared limiter object with ``wait(bytes)``; used by batch downloads."""
    low_speed_limit: int = 0
    """Bytes/second floor per worker; sustained speed below this triggers a timeout. ``0`` disables."""
    low_speed_time: float = DEFAULT_LOW_SPEED_TIME
    """Seconds the speed must stay below ``low_speed_limit`` before failing."""
    headers: Dict[str, str] = field(default_factory=dict)
    user_agent: str = "segpull/0.2.3"
    proxy: Optional[str] = None
    verify_tls: bool = True
    url_refresher: Optional[Callable[[str], str]] = None
    """Optional callback returning a fresh URL when a signed link expires."""
    stall_timeout_ms: int = 0
    """Treat a socket read that blocks this long as a stall. ``0`` uses timeout_ms."""
    refresh_timeout_ms: int = 0
    """Timeout for the refresh probe. ``0`` uses timeout_ms."""
    reassign_at: float = 0.0
    """Automatically reassign remaining work at this progress fraction (0 = off)."""
    reassign_func: Optional[Callable[[ReassignContext], int | None]] = None
    """Optional policy returning a new worker count when reassigning."""
    segment_scheduler: Optional[Callable[[int, int, int], list[tuple[int, int]]]] = None
    """Optional ``(size, chunk_size, max_segments) -> [(start, end-inclusive)]`` planner."""

    # Integrity / resume -------------------------------------------------------
    verify: bool = True
    hash_type: str = "sha256"
    expected_hash: Optional[str] = None
    resume: bool = True
    delete_parts: bool = True
    keep_parts_on_error: bool = True
    state_flush_interval: float = DEFAULT_STATE_FLUSH_INTERVAL
    refresh_interval: float = DEFAULT_REFRESH_INTERVAL

    # Progress / logging -------------------------------------------------------
    progress_callback: Optional[Callable[[Any], None]] = None
    progress_interval: float = DEFAULT_PROGRESS_INTERVAL
    scale_interval: float = DEFAULT_SCALE_INTERVAL
    log_file: Optional[Path] = None
    log_level: str = "INFO"
    log_console: bool = True

    cancel_event: Optional[threading.Event] = None

    on_error: Optional[Callable[[SegpullError], Any]] = None
    """Optional custom error handler; return True or a DownloadResult to suppress the raise."""

    def __post_init__(self) -> None:
        """Coerce and validate every field of a freshly built config."""
        for name in ("dest", "part_dir", "download_dir", "log_file"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, Path):
                setattr(self, name, Path(value))

        if self.thread_mode not in {"fixed", "dynamic", "custom"}:
            raise ConfigError("thread_mode must be one of: fixed, dynamic, custom")
        if self.thread_mode == "custom" and not callable(self.thread_rule):
            raise ConfigError("thread_mode='custom' requires a callable thread_rule")
        if self.thread_rule is not None and not callable(self.thread_rule):
            raise ConfigError("thread_rule must be callable")
        if self.url_refresher is not None and not callable(self.url_refresher):
            raise ConfigError("url_refresher must be callable")
        for callback_name in ("reassign_func", "segment_scheduler", "on_error"):
            callback = getattr(self, callback_name)
            if callback is not None and not callable(callback):
                raise ConfigError(f"{callback_name} must be callable")

        for name in (
            "threads",
            "min_threads",
            "max_threads",
            "chunk_size",
            "max_segments",
            "read_size",
            "timeout_ms",
            "max_retries",
        ):
            value = getattr(self, name)
            if isinstance(value, str):
                value = parse_size(value, field_name=name) if name in {"chunk_size", "read_size"} else int(value)
                setattr(self, name, value)
            elif isinstance(value, float) and name not in {"retry_backoff", "retry_backoff_max"}:
                setattr(self, name, int(value))
        if self.threads < 1:
            raise ConfigError("threads must be >= 1")
        if self.min_threads < 1 or self.max_threads < 1:
            raise ConfigError("min_threads/max_threads must be >= 1")
        if self.min_threads > self.max_threads:
            raise ConfigError("min_threads cannot be greater than max_threads")
        if self.chunk_size < 1:
            raise ConfigError("chunk_size must be >= 1")
        if self.read_size < 1:
            raise ConfigError("read_size must be >= 1")
        if self.max_segments < 1:
            raise ConfigError("max_segments must be >= 1")
        if self.timeout_ms <= 0:
            raise ConfigError("timeout_ms must be > 0")
        for name in ("stall_timeout_ms", "refresh_timeout_ms"):
            value = int(getattr(self, name))
            if value < 0:
                raise ConfigError(f"{name} must be >= 0")
            setattr(self, name, value)
        self.reassign_at = float(self.reassign_at or 0.0)
        if not 0.0 <= self.reassign_at <= 1.0:
            raise ConfigError("reassign_at must be between 0 and 1")
        if self.max_retries < 0:
            raise ConfigError("max_retries must be >= 0")
        self.retry_limit_per_minute = int(self.retry_limit_per_minute)
        if self.retry_limit_per_minute < 0:
            raise ConfigError("retry_limit_per_minute must be >= 0")
        for name in ("retry_backoff", "retry_backoff_max", "progress_interval", "scale_interval",
                     "state_flush_interval", "refresh_interval"):
            value = getattr(self, name)
            if value is None or float(value) <= 0:
                raise ConfigError(f"{name} must be > 0")
            setattr(self, name, float(value))
        try:
            self.retry_jitter = float(self.retry_jitter)
        except (TypeError, ValueError) as exc:
            raise ConfigError(f"retry_jitter must be a number, got {self.retry_jitter!r}") from exc
        if not 0.0 <= self.retry_jitter <= 1.0:
            raise ConfigError("retry_jitter must be between 0 and 1")

        if self.rate_limit is not None:
            if isinstance(self.rate_limit, bool):
                raise InvalidRateLimitError(
                    "rate_limit must be a positive byte rate or 0/None for unlimited",
                    details={"value": self.rate_limit},
                )
            try:
                if isinstance(self.rate_limit, str):
                    self.rate_limit = parse_size(self.rate_limit, field_name="rate_limit")
                self.rate_limit = int(self.rate_limit)
            except (ConfigError, TypeError, ValueError) as exc:
                raise InvalidRateLimitError(
                    f"invalid rate_limit {self.rate_limit!r}: {exc}",
                    details={"value": self.rate_limit},
                ) from exc
            if self.rate_limit < 0:
                raise InvalidRateLimitError(
                    f"rate_limit must be >= 0, got {self.rate_limit}", details={"value": self.rate_limit}
                )
            if self.rate_limit == 0:
                self.rate_limit = None

        if self.rate_limiter is not None and not callable(getattr(self.rate_limiter, "wait", None)):
            raise ConfigError("rate_limiter must provide a callable wait(bytes) method")

        if isinstance(self.low_speed_limit, str):
            self.low_speed_limit = parse_size(self.low_speed_limit, field_name="low_speed_limit")
        if isinstance(self.low_speed_limit, bool):
            raise ConfigError("low_speed_limit must be a byte rate, not a boolean")
        self.low_speed_limit = int(self.low_speed_limit)
        if self.low_speed_limit < 0:
            raise ConfigError("low_speed_limit must be >= 0")
        self.low_speed_time = float(self.low_speed_time)
        if self.low_speed_time <= 0:
            raise ConfigError("low_speed_time must be > 0")

        for name in ("overwrite", "skip_existing", "verify", "resume", "delete_parts",
                     "keep_parts_on_error", "log_console", "verify_tls"):
            value = getattr(self, name)
            if not isinstance(value, bool):
                setattr(self, name, parse_bool(value, field_name=name))

        self.hash_type = str(self.hash_type).lower().strip()
        try:
            hashlib.new(self.hash_type)
        except (ValueError, TypeError) as exc:
            raise ConfigError(f"unsupported hash_type {self.hash_type!r}") from exc
        if self.expected_hash is not None:
            expected = str(self.expected_hash).strip().lower()
            if ":" in expected:  # allow "sha256:abcd..."
                prefix, expected = expected.split(":", 1)
                if prefix != self.hash_type:
                    raise ConfigError(
                        f"expected_hash prefix {prefix!r} does not match hash_type {self.hash_type!r}"
                    )
            if not re.fullmatch(r"[0-9a-f]+", expected):
                raise ConfigError("expected_hash must be a hexadecimal digest")
            self.expected_hash = expected

        self.log_level = str(self.log_level).upper()
        self.headers = {str(k): str(v) for k, v in dict(self.headers or {}).items()}
        if any(key.lower() == "range" for key in self.headers):
            raise ConfigError("do not set the Range header; segpull manages ranges itself")

    # ------------------------------------------------------------------ config
    @classmethod
    def load(
        cls,
        path: str | Path | None = None,
        *,
        env: bool = True,
        **overrides: Any,
    ) -> "DownloadConfig":
        """
        Build a config from defaults + config file + environment + overrides.

        Args:
            path (str | Path | None, optional): 配置文件路径；为空时按默认位置查找。English: config file path; empty searches default locations. 默认：``None``；default: ``None``.
            env (bool, optional): 是否同时读取环境变量。English: whether environment variables are also read. 默认：``True``；default: ``True``.
            **overrides (Any, optional): 覆盖 DownloadConfig 字段的额外参数。English: extra DownloadConfig field overrides. 默认：空字典；default: empty mapping.
        """

        data: dict[str, Any] = {}
        config_path = _locate_config(path)
        if config_path is not None:
            data.update(_read_config(config_path))
        if env:
            data.update(_env_overrides())
        data = _filter_fields(data)
        unknown = sorted(set(overrides) - _FIELD_NAMES)
        if unknown:
            warnings.warn(
                f"ignoring unknown segpull config key(s): {', '.join(unknown)}",
                RuntimeWarning,
                stacklevel=2,
            )
        # Explicit overrides keep ``None`` so a caller can deliberately reset a
        # persisted value (for example ``rate_limit=None``).
        data.update({key: value for key, value in overrides.items() if key in _FIELD_NAMES})
        return cls(**data)

    @classmethod
    def from_file(cls, path: str | Path, **overrides: Any) -> "DownloadConfig":
        """
        Build a config from a file without environment overrides.

        Args:
            path (str | Path): 配置文件路径。English: config file path.
            **overrides (Any, optional): 覆盖 DownloadConfig 字段的额外参数。English: extra DownloadConfig field overrides. 默认：空字典；default: empty mapping.
        """
        return cls.load(path, env=False, **overrides)

    def copy(self, **changes: Any) -> "DownloadConfig":
        """
        Return a validated copy with the given fields replaced.

        Args:
            **changes (Any, optional): 要覆盖的配置字段。English: configuration fields to override. 默认：空字典；default: empty mapping.
        """

        return replace(self, **changes)

    def with_callback(self, callback: Optional[Callable[[Any], None]]) -> "DownloadConfig":
        """
        Return a copy that reports progress through ``callback``.

        Args:
            callback (Optional[Callable[[Any], None]]): 回调函数。English: callback function.
        """
        return self.copy(progress_callback=callback)


_FIELD_NAMES: set[str] = {f.name for f in fields(DownloadConfig)}


def _filter_fields(data: Mapping[str, Any]) -> dict[str, Any]:
    """
    Drop unknown and ``None`` keys, warning about unknown field names.

    Args:
        data (Mapping[str, Any]): 配置字段字典。English: mapping of configuration fields.
    """
    unknown = sorted(set(data) - _FIELD_NAMES)
    if unknown:
        warnings.warn(
            f"ignoring unknown segpull config key(s): {', '.join(unknown)}",
            RuntimeWarning,
            stacklevel=3,
        )
    return {k: v for k, v in data.items() if k in _FIELD_NAMES and v is not None}


def _locate_config(path: str | Path | None) -> Path | None:
    """
    Find the config from an explicit path, env var or standard locations.

    Args:
        path (str | Path | None): 显式指定的配置文件路径；为空时自动查找。English: explicit config file path; empty searches automatically.
    """
    if path is not None:
        candidate = Path(path).expanduser()
        if not candidate.is_file():
            raise ConfigError(f"config file not found: {candidate}")
        return candidate

    env_path = os.environ.get("SEGPULL_CONFIG")
    if env_path:
        candidate = Path(env_path).expanduser()
        if not candidate.is_file():
            raise ConfigError(f"SEGPULL_CONFIG points to a missing file: {candidate}")
        return candidate

    candidates = [Path.cwd() / "segpull.toml", Path.cwd() / "segpull.json"]
    home = Path.home()
    candidates.append(home / ".config" / "segpull" / "config.toml")
    if os.name == "nt":
        appdata = os.environ.get("APPDATA")
        if appdata:
            candidates.append(Path(appdata) / "segpull" / "config.toml")
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    return None


def _read_config(path: Path) -> dict[str, Any]:
    """
    Load a JSON or TOML config file and unwrap its ``segpull`` section.

    Args:
        path (Path): 要读取的配置文件路径。English: config file path to read.
    """
    try:
        if path.suffix.lower() == ".json":
            with path.open("r", encoding="utf-8") as handle:
                raw = json.load(handle)
        else:
            if tomllib is None:  # pragma: no cover
                raise ConfigError("TOML config requires Python 3.11+ (or provide JSON)")
            with path.open("rb") as handle:
                raw = tomllib.load(handle)
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        raise ConfigError(f"cannot read config file {path}: {exc}") from exc

    if not isinstance(raw, dict):
        raise ConfigError(f"config file {path} must contain a mapping")
    if "segpull" in raw and isinstance(raw["segpull"], dict):
        raw = raw["segpull"]
    elif "tool" in raw and isinstance(raw.get("tool"), dict) and "segpull" in raw["tool"]:
        raw = raw["tool"]["segpull"]
    return dict(raw)


def _env_overrides() -> dict[str, Any]:
    """Read ``SEGPULL_*`` variables into config fields."""

    spec: dict[str, tuple[str, Callable[[str], Any]]] = {
        "dest": ("SEGPULL_DEST", Path),
        "download_dir": ("SEGPULL_DOWNLOAD_DIR", Path),
        "part_dir": ("SEGPULL_PART_DIR", Path),
        "threads": ("SEGPULL_THREADS", int),
        "thread_mode": ("SEGPULL_THREAD_MODE", str),
        "min_threads": ("SEGPULL_MIN_THREADS", int),
        "max_threads": ("SEGPULL_MAX_THREADS", int),
        "chunk_size": ("SEGPULL_CHUNK_SIZE", lambda v: parse_size(v, field_name="SEGPULL_CHUNK_SIZE")),
        "read_size": ("SEGPULL_READ_SIZE", lambda v: parse_size(v, field_name="SEGPULL_READ_SIZE")),
        "max_segments": ("SEGPULL_MAX_SEGMENTS", int),
        "timeout_ms": ("SEGPULL_TIMEOUT_MS", int),
        "stall_timeout_ms": ("SEGPULL_STALL_TIMEOUT_MS", int),
        "refresh_timeout_ms": ("SEGPULL_REFRESH_TIMEOUT_MS", int),
        "reassign_at": ("SEGPULL_REASSIGN_AT", float),
        "max_retries": ("SEGPULL_MAX_RETRIES", int),
        "retry_limit_per_minute": ("SEGPULL_RETRY_LIMIT_PER_MINUTE", int),
        "retry_backoff": ("SEGPULL_RETRY_BACKOFF", float),
        "retry_backoff_max": ("SEGPULL_RETRY_BACKOFF_MAX", float),
        "retry_jitter": ("SEGPULL_RETRY_JITTER", float),
        "rate_limit": ("SEGPULL_RATE_LIMIT", lambda v: parse_size(v, field_name="SEGPULL_RATE_LIMIT")),
        "low_speed_limit": ("SEGPULL_LOW_SPEED_LIMIT", lambda v: parse_size(v, field_name="SEGPULL_LOW_SPEED_LIMIT")),
        "low_speed_time": ("SEGPULL_LOW_SPEED_TIME", float),
        "hash_type": ("SEGPULL_HASH_TYPE", str),
        "expected_hash": ("SEGPULL_EXPECTED_HASH", str),
        "verify": ("SEGPULL_VERIFY", parse_bool),
        "resume": ("SEGPULL_RESUME", parse_bool),
        "delete_parts": ("SEGPULL_DELETE_PARTS", parse_bool),
        "keep_parts_on_error": ("SEGPULL_KEEP_PARTS_ON_ERROR", parse_bool),
        "overwrite": ("SEGPULL_OVERWRITE", parse_bool),
        "skip_existing": ("SEGPULL_SKIP_EXISTING", parse_bool),
        "state_flush_interval": ("SEGPULL_STATE_FLUSH_INTERVAL", float),
        "refresh_interval": ("SEGPULL_REFRESH_INTERVAL", float),
        "progress_interval": ("SEGPULL_PROGRESS_INTERVAL", float),
        "scale_interval": ("SEGPULL_SCALE_INTERVAL", float),
        "log_file": ("SEGPULL_LOG_FILE", Path),
        "log_level": ("SEGPULL_LOG_LEVEL", str),
        "log_console": ("SEGPULL_LOG_CONSOLE", parse_bool),
        "user_agent": ("SEGPULL_USER_AGENT", str),
        "proxy": ("SEGPULL_PROXY", str),
        "verify_tls": ("SEGPULL_VERIFY_TLS", parse_bool),
    }
    result: dict[str, Any] = {}
    for field_name, (env_name, parser) in spec.items():
        raw = os.environ.get(env_name)
        if raw is None or raw == "":
            continue
        try:
            result[field_name] = parser(raw)
        except (ValueError, ConfigError) as exc:
            raise ConfigError(f"invalid {env_name}={raw!r}: {exc}") from exc
    return result


def platform_config_dir() -> Path:
    """Return the per-user configuration directory used by the CLI."""

    if os.name == "nt":
        base = os.environ.get("APPDATA")
        if base:
            return Path(base) / "segpull"
    if sys.platform == "darwin":
        return Path.home() / "Library" / "Application Support" / "segpull"
    return Path.home() / ".config" / "segpull"
