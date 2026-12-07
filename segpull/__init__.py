"""segpull: a dependency-free, multi-threaded HTTP downloader.

Quick start::

    from segpull import download

    result = download("https://example.com/big.iso", dest="downloads/", threads=8)
    print(result.path, result.size, result.checksum)
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable, Iterable

from ._backend import HAS_NATIVE, backend_info, backend_name
from .config import DownloadConfig, ReassignContext, ThreadContext, parse_bool, parse_size
from .downloader import Downloader
from .errors import (
    ChecksumMismatchError,
    ConfigError,
    DownloadCancelled,
    DownloadFailedError,
    FastDLError,
    FastDownloaderError,
    SegpullError,
    IncompleteDownloadError,
    ProbeError,
    RangeNotSupported,
    RetryLimitExceeded,
    SourceChangedError,
)
from .manager import DownloadManager
from .plugins import Panel, PluginRegistry, load_plugins
from .progress import (
    ConsoleProgress,
    ProgressInfo,
    ThreadProgress,
    ThreadProgressSnapshot,
    format_bytes,
    format_eta,
    format_speed,
    null_progress,
)
from .result import DownloadResult

__version__ = "0.2.1"


def download(
    url: str,
    dest: str | Path | None = None,
    *,
    config: DownloadConfig | None = None,
    progress: Callable[[ProgressInfo], None] | None = None,
    expected_hash: str | None = None,
    **overrides: Any,
) -> DownloadResult:
    """Download one URL using a one-off :class:`Downloader`."""

    return Downloader(config).download(
        url,
        dest,
        progress=progress,
        expected_hash=expected_hash,
        **overrides,
    )


def download_many(
    urls: Iterable[str] | str,
    *,
    config: DownloadConfig | None = None,
    concurrency: int = 3,
    **kwargs: Any,
) -> list[DownloadResult]:
    """Download several URLs concurrently and return results in input order."""

    return DownloadManager(config, concurrency=concurrency).download_all(urls, **kwargs)


__all__ = [
    "__version__",
    "HAS_NATIVE",
    "backend_name",
    "backend_info",
    "download",
    "download_many",
    "Downloader",
    "DownloadManager",
    "DownloadConfig",
    "DownloadResult",
    "ProgressInfo",
    "ThreadProgress",
    "ThreadProgressSnapshot",
    "ConsoleProgress",
    "ThreadContext",
    "ReassignContext",
    "Panel",
    "PluginRegistry",
    "load_plugins",
    "null_progress",
    "parse_size",
    "parse_bool",
    "format_bytes",
    "format_speed",
    "format_eta",
    "SegpullError",
    "FastDownloaderError",
    "FastDLError",
    "ConfigError",
    "ProbeError",
    "RangeNotSupported",
    "SourceChangedError",
    "RetryLimitExceeded",
    "ChecksumMismatchError",
    "IncompleteDownloadError",
    "DownloadCancelled",
    "DownloadFailedError",
]
