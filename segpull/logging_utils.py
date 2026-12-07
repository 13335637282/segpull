"""Logging setup for segpull.

The library never configures logging at import time. :func:`configure_logging`
is called by each download task with the task's configuration and is a no-op if
the requested setup is already active.
"""

from __future__ import annotations

import logging
import logging.handlers
import sys
import threading
from pathlib import Path
from typing import Final, Optional

_LOGGER_NAME: str = "segpull"
_HANDLER_MARK: str = "_segpull_handler"
_lock: Final = threading.RLock()
_current: tuple[str, str, bool] | None = None
_configured_logger: logging.Logger = logging.getLogger(_LOGGER_NAME)
_configured_logger.addHandler(logging.NullHandler())
_configured_logger.propagate = False

FORMAT: str = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
DATE_FORMAT: str = "%Y-%m-%d %H:%M:%S"


def get_logger(name: str | None = None) -> logging.Logger:
    """
    Return the ``segpull`` logger (or a child logger).

    Args:
        name (str | None, optional): 名称。English: name. 默认：``None``；default: ``None``.
    """

    if not name or name == _LOGGER_NAME:
        return _configured_logger
    if name.startswith(_LOGGER_NAME + "."):
        return logging.getLogger(name)
    return logging.getLogger(f"{_LOGGER_NAME}.{name}")


def configure_logging(
    log_file: str | Path | None = None,
    level: str | int = "INFO",
    console: bool = True,
    *,
    max_bytes: int = 5 * 1024 * 1024,
    backup_count: int = 3,
) -> logging.Logger:
    """
    Configure the ``segpull`` logger.

    Parameters
    ----------
    log_file:
        Optional path to a rotating log file.
    level:
        Log level name or numeric level.
    console:
        Whether to emit records to stderr.

    Args:
        log_file (str | Path | None, optional): 日志文件路径；为空时只输出到控制台。English: log file path; empty means console only. 默认：``None``；default: ``None``.
        level (str | int, optional): 日志级别，如 INFO 或 DEBUG。English: logging level such as INFO or DEBUG. 默认：``'INFO'``；default: ``'INFO'``.
        console (bool, optional): 是否输出到控制台。English: whether to log to the console. 默认：``True``；default: ``True``.
        max_bytes (int, optional): 单个日志文件的最大字节数。English: maximum bytes per log file. 默认：``5 * 1024 * 1024``；default: ``5 * 1024 * 1024``.
        backup_count (int, optional): 保留的轮转日志文件数量。English: number of rotated log files to keep. 默认：``3``；default: ``3``.
    """

    global _current
    file_key = str(Path(log_file).expanduser().resolve()) if log_file else ""
    if isinstance(level, int):
        numeric_level = level
        level_name = logging.getLevelName(level)
    else:
        level_name = str(level).upper()
        parsed_level = logging.getLevelName(level_name)
        numeric_level = parsed_level if isinstance(parsed_level, int) else logging.INFO
        if not isinstance(parsed_level, int):
            level_name = "INFO"
    key = (file_key, level_name, bool(console))
    with _lock:
        if _current == key:
            return _configured_logger

        for handler in list(_configured_logger.handlers):
            if getattr(handler, _HANDLER_MARK, False):
                _configured_logger.removeHandler(handler)
                try:
                    handler.close()
                except Exception:  # pragma: no cover - logging teardown
                    pass

        _configured_logger.setLevel(numeric_level)

        formatter = logging.Formatter(FORMAT, DATE_FORMAT)

        if console:
            stream = logging.StreamHandler(sys.stderr)
            stream.setFormatter(formatter)
            stream.setLevel(numeric_level)
            setattr(stream, _HANDLER_MARK, True)
            _configured_logger.addHandler(stream)

        if file_key:
            path = Path(log_file).expanduser()
            path.parent.mkdir(parents=True, exist_ok=True)
            file_handler = logging.handlers.RotatingFileHandler(
                path,
                maxBytes=max_bytes,
                backupCount=backup_count,
                encoding="utf-8",
                delay=True,
            )
            file_handler.setFormatter(formatter)
            file_handler.setLevel(numeric_level)
            setattr(file_handler, _HANDLER_MARK, True)
            _configured_logger.addHandler(file_handler)

        _current = key
        return _configured_logger


def reset_logging() -> None:
    """Remove handlers installed by :func:`configure_logging` (mostly for tests)."""

    global _current
    with _lock:
        for handler in list(_configured_logger.handlers):
            if getattr(handler, _HANDLER_MARK, False):
                _configured_logger.removeHandler(handler)
                try:
                    handler.close()
                except Exception:  # pragma: no cover
                    pass
        _current = None


def quiet_logging() -> None:
    """Disable segpull output while keeping propagation off."""

    global _current
    with _lock:
        for handler in list(_configured_logger.handlers):
            if getattr(handler, _HANDLER_MARK, False):
                _configured_logger.removeHandler(handler)
                try:
                    handler.close()
                except Exception:  # pragma: no cover
                    pass
        _configured_logger.addHandler(logging.NullHandler())
        _current = ("", "NULL", False)
