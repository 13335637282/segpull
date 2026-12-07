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
    DiskSpaceInsufficientError,
    DownloadCancelled,
    DownloadFailedError,
    ErrorCode,
    FastDLError,
    FastDownloaderError,
    IncompleteDownloadError,
    InvalidRateLimitError,
    NetworkTimeoutError,
    PartsDirCreateError,
    PartsDirOccupiedError,
    ProbeError,
    RangeNotSupported,
    RetryLimitExceeded,
    SegpullError,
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

__version__ = "0.2.3"


def download(
    url: str,
    dest: str | Path | None = None,
    *,
    config: DownloadConfig | None = None,
    progress: Callable[[ProgressInfo], None] | None = None,
    expected_hash: str | None = None,
    on_error: Callable[[SegpullError], Any] | None = None,
    **overrides: Any,
) -> DownloadResult:
    """
    Download one URL using a one-off :class:`Downloader`.

    Args:
        url (str): 下载地址。English: download URL.
        dest (str | Path | None, optional): 目标文件或目录；为空时使用默认目录。English: destination file or directory; defaults to the configured directory. 默认：``None``；default: ``None``.
        config (DownloadConfig | None, optional): 下载配置对象。English: download configuration object. 默认：``None``；default: ``None``.
        progress (Callable[[ProgressInfo], None] | None, optional): 进度回调，接收 ProgressInfo。English: progress callback receiving a ProgressInfo. 默认：``None``；default: ``None``.
        expected_hash (str | None, optional): 期望的校验值；为空时不校验。English: expected checksum; empty disables verification. 默认：``None``；default: ``None``.
        on_error (Callable[[SegpullError], Any] | None, optional): 自定义错误处理；返回 True 或 DownloadResult 可抑制抛错。English: custom error handler; return True or a DownloadResult to suppress the raise. 默认：``None``；default: ``None``.
        **overrides (Any, optional): 覆盖 DownloadConfig 字段的额外参数。English: extra DownloadConfig field overrides. 默认：空字典；default: empty mapping.
    """

    return Downloader(config).download(
        url,
        dest,
        progress=progress,
        expected_hash=expected_hash,
        on_error=on_error,
        **overrides,
    )


def download_many(
    urls: Iterable[str] | str,
    *,
    config: DownloadConfig | None = None,
    concurrency: int = 3,
    **kwargs: Any,
) -> list[DownloadResult]:
    """
    Download several URLs concurrently and return results in input order.

    Args:
        urls (Iterable[str] | str): 下载地址列表。English: list of download URLs.
        config (DownloadConfig | None, optional): 下载配置对象。English: download configuration object. 默认：``None``；default: ``None``.
        concurrency (int, optional): 同时下载的文件数量。English: number of files downloaded concurrently. 默认：``3``；default: ``3``.
        **kwargs (Any, optional): 转发给下载管理器的额外参数。English: extra keyword arguments forwarded to the download manager. 默认：空字典；default: empty mapping.
    """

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
    "ErrorCode",
    "FastDownloaderError",
    "FastDLError",
    "ConfigError",
    "InvalidRateLimitError",
    "PartsDirOccupiedError",
    "PartsDirCreateError",
    "DiskSpaceInsufficientError",
    "NetworkTimeoutError",
    "ProbeError",
    "RangeNotSupported",
    "SourceChangedError",
    "RetryLimitExceeded",
    "ChecksumMismatchError",
    "IncompleteDownloadError",
    "DownloadCancelled",
    "DownloadFailedError",
]
