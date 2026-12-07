"""Optional HTTP/2 download add-on built on ``httpx``.

The core :mod:`segpull` package deliberately uses only the standard library.
This module is imported explicitly (or through the ``segpull[http2]`` extra) and
is not loaded by ``import segpull``.  It provides a small Range-based downloader
for servers that benefit from HTTP/2 multiplexing, while reusing the core
config, part-file, hashing and rate-limit helpers.

Install with ``pip install "segpull[http2]"``.  Without ``httpx``/``h2`` the
module raises a clear :class:`RuntimeError` instead of breaking the core import.
"""

from __future__ import annotations

import hashlib
import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable

from .config import DownloadConfig
from .errors import ChecksumMismatchError, RangeNotSupported, SegpullError
from .limiter import RateLimiter
from .net import build_headers, ensure_parent, resolve_dest
from .progress import ProgressInfo, format_speed
from .result import DownloadResult
from .state import part_path

try:  # pragma: no cover - optional dependency branch
    import httpx
except Exception:  # noqa: BLE001
    httpx = None  # type: ignore[assignment]

try:  # pragma: no cover - h2 is only needed for real HTTP/2
    import h2  # noqa: F401
except Exception:  # noqa: BLE001
    _HAS_H2 = False
else:
    _HAS_H2 = True

HAS_HTTPX: bool = httpx is not None
"""True when the optional ``httpx`` dependency is importable."""

HAS_H2: bool = HAS_HTTPX and _HAS_H2
"""True when HTTP/2 negotiation is available (``httpx[http2]``)."""

ProgressCallback = Callable[[ProgressInfo], None]


class Http2Downloader:
    """Range downloader that uses ``httpx`` and, when available, HTTP/2 streams."""

    def __init__(self, config: DownloadConfig | None = None) -> None:
        """
        Create an HTTP/2 downloader.

        Args:
            config (DownloadConfig | None, optional): 下载配置；为空时读取默认值。English: download configuration; defaults to ``DownloadConfig.load()``. 默认：``None``；default: ``None``.
        """
        if not HAS_HTTPX:
            raise RuntimeError('httpx is not installed; run: pip install "segpull[http2]"')
        self.config = config or DownloadConfig.load()
        self._client: Any = None
        self._limiter: RateLimiter | None = (
            self.config.rate_limiter
            if self.config.rate_limiter is not None
            else (
                RateLimiter(self.config.rate_limit)
                if self.config.rate_limit
                else None
            )
        )

    def _make_client(self) -> Any:
        """Build one thread-safe ``httpx.Client`` for this download."""
        headers = build_headers(self.config)
        timeout = max(1, self.config.timeout_ms) / 1000.0
        return httpx.Client(
            http2=HAS_H2,
            follow_redirects=True,
            verify=self.config.verify_tls,
            proxy=self.config.proxy,
            timeout=timeout,
            headers=headers,
        )

    def download(
        self,
        url: str,
        dest: str | Path | None = None,
        *,
        progress: ProgressCallback | None = None,
        expected_hash: str | None = None,
        **overrides: Any,
    ) -> DownloadResult:
        """
        Download one URL over HTTP/2 (or HTTP/1.1 when the server chooses it).

        Args:
            url (str): 下载地址。English: source URL.
            dest (str | Path | None, optional): 目标文件或目录。English: destination file or directory. 默认：``None``；default: ``None``.
            progress (ProgressCallback | None, optional): 进度回调。English: optional progress callback. 默认：``None``；default: ``None``.
            expected_hash (str | None, optional): 期望哈希，可带算法前缀。English: expected checksum, optionally ``algo:digest``. 默认：``None``；default: ``None``.
            **overrides (Any, optional): 覆盖 DownloadConfig 字段。English: DownloadConfig field overrides. 默认：空；default: empty.
        """
        cfg = self.config.copy(**overrides) if overrides else self.config
        started = time.monotonic()
        client = self._make_client()
        self._client = client
        try:
            response = client.head(url)
            if response.status_code >= 400:
                response = client.get(url, headers={"Range": "bytes=0-0"})
            filename = _filename(response, url)
            target = resolve_dest(dest, cfg, filename)
            ensure_parent(target)
            total = _content_length(response)
            ranges = _accepts_ranges(response)
            final_url = str(response.url)
            redirects = tuple(str(item.url) for item in response.history)
            response.close()
            if not ranges or total is None or total <= 0:
                return self._download_single(
                    client,
                    url,
                    target,
                    cfg,
                    progress,
                    expected_hash,
                    started,
                    final_url,
                    redirects,
                )
            parts = _part_paths(target, cfg, total)
            for path in parts:
                if path.exists() and path.stat().st_size > 0:
                    path.unlink()
            chunks = _plan_segments(total, cfg)
            lock = __import__("threading").Lock()
            done = {"bytes": 0, "retries": 0}
            limit = self._limiter

            def run_one(index: int, start: int, end: int) -> None:
                """
                Download one planned segment.

                Args:
                    index (int): 分片序号。English: zero-based segment index.
                    start (int): 起始字节。English: inclusive start byte.
                    end (int): 结束字节。English: inclusive end byte.
                """
                self._download_segment(
                    client,
                    url,
                    parts[index],
                    start,
                    end,
                    cfg,
                    limit,
                    lock,
                    done,
                    progress,
                    target,
                    total,
                    started,
                )

            tasks = [
                lambda index=index, start=start, end=end: run_one(index, start, end)
                for index, (start, end) in enumerate(chunks)
            ]
            workers = max(1, min(int(cfg.threads), len(tasks)))
            try:
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    list(pool.map(lambda task: task(), tasks))
            except RangeNotSupported:
                for part in parts:
                    part.unlink(missing_ok=True)
                return self._download_single(
                    client,
                    url,
                    target,
                    cfg,
                    progress,
                    expected_hash,
                    started,
                    final_url,
                    redirects,
                )
            checksum = self._merge(target, parts, cfg)
            if expected_hash:
                _verify_checksum(checksum, expected_hash, cfg.hash_type)
            return DownloadResult(
                url=url,
                path=target,
                size=total,
                elapsed=time.monotonic() - started,
                retries=int(done["retries"]),
                checksum=checksum,
                hash_type=cfg.hash_type,
                threads=workers,
                final_url=final_url,
                redirects=redirects,
            )
        finally:
            client.close()
            self._client = None

    def _download_single(
        self,
        client: Any,
        url: str,
        target: Path,
        cfg: DownloadConfig,
        progress: ProgressCallback | None,
        expected_hash: str | None,
        started: float,
        final_url: str,
        redirects: tuple[str, ...],
    ) -> DownloadResult:
        """
        Stream a response that does not support byte ranges.

        Args:
            client (Any): 已配置的 httpx 客户端。English: configured ``httpx.Client``.
            url (str): 下载地址。English: source URL.
            target (Path): 最终目标路径。English: final destination path.
            cfg (DownloadConfig): 生效配置。English: effective download configuration.
            progress (ProgressCallback | None): 进度回调。English: optional progress callback.
            expected_hash (str | None): 期望哈希。English: expected checksum.
            started (float): 开始时间。English: monotonic start timestamp.
            final_url (str): 最终 URL。English: final URL after redirects.
            redirects (tuple[str, ...]): 重定向链。English: redirect chain.
        """
        temporary = target.with_name(f".{target.name}.http2.tmp")
        hasher = hashlib.new(cfg.hash_type)
        downloaded = 0
        try:
            with client.stream("GET", url) as response:
                response.raise_for_status()
                final_url = str(response.url)
                total = _content_length(response) or 0
                with temporary.open("wb") as handle:
                    for chunk in response.iter_bytes(cfg.read_size):
                        handle.write(chunk)
                        hasher.update(chunk)
                        downloaded += len(chunk)
                        _emit(progress, url, target.name, downloaded, total, 1, 0, started)
                        if self._limiter is not None:
                            self._limiter.wait(len(chunk))
            os.replace(temporary, target)
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
        checksum = hasher.hexdigest()
        if expected_hash:
            _verify_checksum(checksum, expected_hash, cfg.hash_type)
        return DownloadResult(
            url=url,
            path=target,
            size=downloaded,
            elapsed=time.monotonic() - started,
            checksum=checksum,
            hash_type=cfg.hash_type,
            final_url=final_url,
            redirects=redirects,
        )

    def _download_segment(
        self,
        client: Any,
        url: str,
        path: Path,
        start: int,
        end: int,
        cfg: DownloadConfig,
        limit: RateLimiter | None,
        lock: Any,
        done: dict[str, int],
        progress: ProgressCallback | None,
        target: Path,
        total: int,
        started: float,
    ) -> None:
        """
        Download one inclusive byte range into its own part file.

        Args:
            client (Any): 已配置的 httpx 客户端。English: configured ``httpx.Client``.
            url (str): 下载地址。English: source URL.
            path (Path): 分片文件路径。English: part-file path.
            start (int): 起始字节。English: inclusive start byte.
            end (int): 结束字节。English: inclusive end byte.
            cfg (DownloadConfig): 生效配置。English: effective configuration.
            limit (RateLimiter | None): 共享限速器。English: shared rate limiter or ``None``.
            lock (Any): 共享计数锁。English: lock protecting shared counters.
            done (dict[str, int]): 共享下载/重试计数。English: shared byte/retry counters.
            progress (ProgressCallback | None): 进度回调。English: optional progress callback.
            target (Path): 最终目标路径。English: final destination path.
            total (int): 文件总大小。English: total size in bytes.
            started (float): 开始时间。English: monotonic start timestamp.
        """
        ensure_parent(path)
        headers = {"Range": f"bytes={start}-{end}"}
        last_error: BaseException | None = None
        for attempt in range(cfg.max_retries or 1):
            try:
                with client.stream("GET", url, headers=headers) as response:
                    if response.status_code == 200 and (start, end) != (0, total - 1):
                        raise RangeNotSupported(
                            "server ignored Range while using HTTP/2 add-on",
                            url=url,
                        )
                    if response.status_code not in (200, 206):
                        raise SegpullError(
                            f"HTTP {response.status_code} for segment at {start}",
                            details={"status": response.status_code},
                        )
                    with path.open("wb") as handle:
                        written = start
                        for chunk in response.iter_bytes(cfg.read_size):
                            handle.write(chunk)
                            written += len(chunk)
                            with lock:
                                done["bytes"] += len(chunk)
                                downloaded = done["bytes"]
                            _emit(
                                progress,
                                url,
                                target.name,
                                downloaded,
                                total,
                                cfg.threads,
                                int(done["retries"]),
                                started,
                            )
                            if limit is not None:
                                limit.wait(len(chunk))
                return
            except (OSError, SegpullError) as exc:
                last_error = exc
                with lock:
                    done["retries"] += 1
                if attempt + 1 >= (cfg.max_retries or 1):
                    break
                time.sleep(min(30.0, cfg.retry_backoff * (2**attempt)))
        assert last_error is not None
        raise last_error

    def _merge(self, target: Path, parts: list[Path], cfg: DownloadConfig) -> str:
        """
        Concatenate part files into the target and return the checksum.

        Args:
            target (Path): 最终目标路径。English: final destination path.
            parts (list[Path]): 有序分片路径。English: ordered part-file paths.
            cfg (DownloadConfig): 生效配置。English: effective configuration.
        """
        temporary = target.with_name(f".{target.name}.http2.tmp")
        hasher = hashlib.new(cfg.hash_type)
        ensure_parent(target)
        with temporary.open("wb") as output:
            for part in parts:
                with part.open("rb") as source:
                    while True:
                        chunk = source.read(cfg.read_size)
                        if not chunk:
                            break
                        output.write(chunk)
                        hasher.update(chunk)
        os.replace(temporary, target)
        if cfg.delete_parts:
            for part in parts:
                part.unlink(missing_ok=True)
        return hasher.hexdigest()


def download_http2(
    url: str,
    dest: str | Path | None = None,
    *,
    config: DownloadConfig | None = None,
    progress: ProgressCallback | None = None,
    expected_hash: str | None = None,
    **overrides: Any,
) -> DownloadResult:
    """
    One-shot convenience wrapper for :class:`Http2Downloader`.

    Args:
        url (str): 下载地址。English: source URL.
        dest (str | Path | None, optional): 目标文件或目录。English: destination file or directory. 默认：``None``；default: ``None``.
        config (DownloadConfig | None, optional): 基础配置。English: base configuration. 默认：``None``；default: ``None``.
        progress (ProgressCallback | None, optional): 进度回调。English: progress callback. 默认：``None``；default: ``None``.
        expected_hash (str | None, optional): 期望哈希。English: expected checksum. 默认：``None``；default: ``None``.
        **overrides (Any, optional): 覆盖配置。English: configuration overrides. 默认：空；default: empty.
    """
    return Http2Downloader(config).download(
        url,
        dest,
        progress=progress,
        expected_hash=expected_hash,
        **overrides,
    )


def _filename(response: Any, url: str) -> str:
    """
    Pick a safe filename from Content-Disposition or the URL.

    Args:
        response (Any): HTTP 响应。English: HTTP response.
        url (str): 原始 URL。English: original URL.
    """
    from .net import filename_from_headers, filename_from_url, sanitize_filename

    name = filename_from_headers(response.headers)
    return sanitize_filename(name or filename_from_url(url))


def _content_length(response: Any) -> int | None:
    """
    Read Content-Length from a response.

    Args:
        response (Any): HTTP 响应。English: HTTP response.
    """
    value = response.headers.get("content-length")
    try:
        return int(value) if value is not None else None
    except ValueError:
        return None


def _accepts_ranges(response: Any) -> bool:
    """
    Return whether the server advertises byte-range support.

    Args:
        response (Any): HTTP 响应。English: HTTP response.
    """
    return response.headers.get("accept-ranges", "").lower() != "none"


def _plan_segments(total: int, cfg: DownloadConfig) -> list[tuple[int, int]]:
    """
    Split a total size into inclusive byte ranges.

    Args:
        total (int): 文件总大小。English: total size in bytes.
        cfg (DownloadConfig): 生效配置。English: effective configuration.
    """
    chunk = max(1, int(cfg.chunk_size))
    count = max(1, min(int(cfg.max_segments), (total + chunk - 1) // chunk))
    chunk = max(1, (total + count - 1) // count)
    return [
        (start, min(total - 1, start + chunk - 1))
        for start in range(0, total, chunk)
    ]


def _part_paths(target: Path, cfg: DownloadConfig, total: int) -> list[Path]:
    """
    Return the part paths for a segmented HTTP/2 download.

    Args:
        target (Path): 最终目标路径。English: final destination path.
        cfg (DownloadConfig): 生效配置。English: effective configuration.
        total (int): 文件总大小。English: total size in bytes.
    """
    part_dir = cfg.part_dir
    if part_dir is None:
        part_dir = target.parent / f".{target.name}.parts"
    return [part_path(part_dir, target.name, index) for index, _ in enumerate(_plan_segments(total, cfg))]


def _emit(
    progress: ProgressCallback | None,
    url: str,
    filename: str,
    downloaded: int,
    total: int,
    threads: int,
    retries: int,
    started: float,
) -> None:
    """
    Emit one progress record.

    Args:
        progress (ProgressCallback | None): 进度回调。English: optional progress callback.
        url (str): 下载地址。English: source URL.
        filename (str): 文件名。English: destination filename.
        downloaded (int): 已下载字节。English: bytes downloaded.
        total (int): 总字节。English: total bytes.
        threads (int): 线程数。English: worker count.
        retries (int): 重试次数。English: retry count.
        started (float): 开始时间。English: monotonic start timestamp.
    """
    if progress is None:
        return
    elapsed = max(1e-9, time.monotonic() - started)
    speed = downloaded / elapsed
    eta = (total - downloaded) / speed if total > downloaded and speed > 0 else None
    progress(
        ProgressInfo(
            url=url,
            filename=filename,
            status="downloading",
            downloaded=downloaded,
            total=total,
            speed=speed,
            eta=eta,
            threads=threads,
            retries=retries,
            elapsed=elapsed,
        )
    )


def _verify_checksum(actual: str, expected: str, default_algorithm: str) -> None:
    """
    Compare an actual digest with ``algo:digest`` or a bare digest.

    Args:
        actual (str): 实际摘要。English: actual digest.
        expected (str): 期望摘要。English: expected digest.
        default_algorithm (str): 默认算法。English: fallback hash algorithm.
    """
    algorithm = default_algorithm
    wanted = expected
    if ":" in expected:
        prefix, value = expected.split(":", 1)
        if prefix in hashlib.algorithms_available:
            algorithm, wanted = prefix, value
    if actual.lower() != wanted.lower():
        raise ChecksumMismatchError(wanted, actual, algorithm=algorithm)


__all__ = ["HAS_H2", "HAS_HTTPX", "Http2Downloader", "download_http2"]
