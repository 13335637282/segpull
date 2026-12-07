"""The core segmented, resumable download engine."""

from __future__ import annotations

import errno
import hashlib
import hmac
import http.client
import math
import os
import queue
import random
import shutil
import threading
import time
import urllib.error
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from ._backend import Thread as WorkerThread
from .config import DownloadConfig, ThreadContext
from .errors import (
    ChecksumMismatchError,
    DiskSpaceInsufficientError,
    DownloadCancelled,
    DownloadFailedError,
    ErrorCode,
    IncompleteDownloadError,
    NetworkTimeoutError,
    PartsDirCreateError,
    PartsDirOccupiedError,
    ProbeError,
    RangeNotSupported,
    RetryLimitExceeded,
    SegpullError,
    SourceChangedError,
)
from .limiter import RateLimiter
from .logging_utils import configure_logging, get_logger
from .net import (
    SourceInfo,
    build_headers,
    is_expired_error,
    is_timeout_error,
    make_opener,
    open_url,
    parse_content_range,
    probe,
    request_headers,
    resolve_dest,
)
from .progress import ProgressInfo, ThreadProgress, ThreadProgressSnapshot
from .result import DownloadResult
from .state import (
    build_state,
    load_state,
    part_path,
    remove_state,
    same_dest,
    save_state,
    state_path,
)

_READ_CHUNK: int = 256 * 1024
_MERGE_CHUNK: int = 1024 * 1024
_FATAL_ERRNOS: set[int] = {errno.ENOSPC, errno.EDQUOT, errno.EROFS, errno.EACCES, errno.EPERM}
_RETRY_WINDOW_SECONDS: float = 60.0


def _looks_like_timeout(exc: BaseException) -> bool:
    """
    Return whether an exception message or cause looks like a network timeout.

    Args:
        exc (BaseException): 捕获到的异常对象。English: captured exception object.
    """
    if is_timeout_error(exc):
        return True
    text = str(exc).lower()
    return "timed out" in text or "timeout" in text


def _call_error_handler(
    handler: Callable[[SegpullError], Any] | None,
    error: SegpullError,
    *,
    url: str,
    dest: Path | None = None,
    retries: int = 0,
    elapsed: float = 0.0,
    final_url: str = "",
    redirects: tuple[str, ...] = (),
) -> DownloadResult | None:
    """
    Invoke an optional ``on_error`` handler and normalise its return value.

    Args:
        handler (Callable[[SegpullError], Any] | None): 用户错误回调。English: user error callback.
        error (SegpullError): 已归一化的 segpull 错误。English: normalised segpull error.
        url (str): 下载地址。English: download URL.
        dest (Path | None, optional): 目标路径。English: destination path. 默认：``None``；default: ``None``.
        retries (int, optional): 已重试次数。English: retry count. 默认：``0``；default: ``0``.
        elapsed (float, optional): 已用秒数。English: elapsed seconds. 默认：``0.0``；default: ``0.0``.
        final_url (str, optional): 最终 URL。English: final URL. 默认：``''``；default: ``''``.
        redirects (tuple[str, ...], optional): 重定向链。English: redirect chain. 默认：空元组；default: empty tuple.

    Returns:
        DownloadResult | None: 回调返回的结果；``None`` 表示继续抛出。English: handled result, or ``None`` to re-raise.
    """
    if handler is None:
        return None
    outcome = handler(error)
    if isinstance(outcome, DownloadResult):
        return outcome
    if outcome is True:
        return DownloadResult(
            url=url,
            path=dest,
            size=0,
            elapsed=elapsed,
            retries=retries,
            error=error,
            final_url=final_url,
            redirects=redirects,
        )
    return None


@dataclass
class Segment:
    """One contiguous byte range of the remote file."""
    index: int
    start: int
    end: int | None
    downloaded: int = 0
    completed: bool = False
    retries: int = 0
    status: str = "pending"

    @property
    def length(self) -> int | None:
        """Number of bytes in the segment, or ``None`` when open-ended."""
        if self.end is None:
            return None
        return self.end - self.start + 1


@dataclass
class _Sample:
    """A single (time, downloaded-bytes) point used to estimate speed."""
    when: float
    downloaded: int


@dataclass
class _ThreadSlot:
    """Mutable per-worker state used to build :class:`ThreadProgress`."""

    name: str
    ident: int | None
    status: str = "waiting"
    segment: Segment | None = None
    completed_bytes: int = 0
    segments_done: int = 0
    error: BaseException | None = None
    last_bytes: int | None = None
    last_when: float = 0.0
    speed: float = 0.0


class _Task:
    """One download job. A new instance is created for every call."""

    def __init__(self, url: str, config: DownloadConfig) -> None:
        """
        Initialise per-download state, workers and progress bookkeeping.

        Args:
            url (str): 下载地址。English: download URL.
            config (DownloadConfig): 下载配置对象。English: download configuration object.
        """
        self.url = url
        self.cfg = config
        self.log = get_logger("download")

        self.info: SourceInfo | None = None
        self.filename = ""
        self.dest: Path | None = None
        self.final_url = url
        self.etag: str | None = None
        self.last_modified: str | None = None
        self._total_size: int | None = None
        self._segments: list[Segment] = []
        self._part_dir: Path | None = None
        self._part_dir_is_default = False
        self._state_file: Path | None = None
        self._tmp_path: Path | None = None
        self._opener = make_opener(proxy=config.proxy, verify_tls=config.verify_tls)
        self._limiter: Any = config.rate_limiter
        if self._limiter is None and config.rate_limit:
            self._limiter = RateLimiter(
                config.rate_limit,
                burst=max(config.read_size, min(1024 * 1024, max(1, config.rate_limit // 2))),
            )

        # Concurrency bookkeeping
        self._cv = threading.Condition()
        self._workers: list[Any] = []
        self._active = 0
        self._max_active = 0
        self._desired = 1
        self._target = 1
        self._pending: queue.Queue[int] = queue.Queue()
        self._stop = threading.Event()
        self._error: BaseException | None = None
        self._error_lock = threading.Lock()
        self._cancel_event = config.cancel_event
        self._redirects: tuple[str, ...] = ()

        # Reassignment bookkeeping
        self._reassign_event = threading.Event()
        self._auto_reassigned = False
        self._reassignments = 0

        # Per-thread progress bookkeeping (read from other threads).
        self._thread_slots: list[_ThreadSlot] = []
        self._threads_lock = threading.Lock()

        # Progress bookkeeping
        self._started = time.monotonic()
        self._status = "starting"
        self._retries = 0
        self._retry_times: dict[int, deque[float]] = {}
        self._samples: deque[_Sample] = deque()
        self._speed = 0.0
        self._last_emit = 0.0
        self._last_emitted_status = ""
        self._last_tick = time.monotonic()

        # State bookkeeping
        self._state_lock = threading.Lock()
        self._last_state_save = 0.0
        self._refresh_lock = threading.Lock()
        self._last_refresh = 0.0
        self._done = False
        self._checksum: str | None = None
        self._skipped = False

    # ------------------------------------------------------------------ public
    def run(self) -> DownloadResult:
        """Probe, download, verify and merge the file, returning the result."""
        configure_logging(self.cfg.log_file, self.cfg.log_level, self.cfg.log_console)
        self.log.info("Downloading %s", self.url)
        try:
            self._prepare()
            if self._skipped:
                return self._result(skipped=True)
            if self._total_size == 0:
                return self._finish_empty()
            self._download_data()
            return self._finalize()
        except Exception as exc:  # noqa: BLE001 - wrapped below
            error = self._finalize_error(exc)
            self._status = "cancelled" if isinstance(error, DownloadCancelled) else "error"
            self._emit(force=True, error=error)
            self.log.error("Download failed: %s (%s)", self.url, error)
            assert isinstance(error, SegpullError)
            handled = _call_error_handler(
                self.cfg.on_error,
                error,
                url=self.url,
                dest=self.dest,
                retries=self._retries,
                elapsed=time.monotonic() - self._started,
                final_url=self.final_url,
                redirects=self._redirects,
            )
            if handled is not None:
                return handled
            if isinstance(error, DownloadCancelled):
                raise error from None
            raise error from exc

    # ---------------------------------------------------------------- thread view
    def thread_progress(self) -> ThreadProgressSnapshot:
        """Return a point-in-time snapshot of every worker thread.

        This method is safe to call from another thread while :meth:`run` is
        executing.  It only reads counters, never waits for I/O.
        """

        now = time.monotonic()
        with self._threads_lock:
            entries: list[ThreadProgress] = []
            for slot in self._thread_slots:
                segment = slot.segment
                if segment is None:
                    segment_index = None
                    start = None
                    end = None
                    segment_total = None
                    current = 0
                else:
                    segment_index = segment.index
                    start = segment.start
                    end = segment.end
                    segment_total = segment.length
                    if segment.completed and segment_total is not None:
                        current = segment_total
                    else:
                        current = segment.downloaded
                    if segment_total is not None:
                        current = min(current, segment_total)

                bytes_done = slot.completed_bytes + current
                if slot.last_bytes is None:
                    speed = 0.0
                    slot.last_bytes = bytes_done
                    slot.last_when = now
                else:
                    elapsed = now - slot.last_when
                    if elapsed >= 0.05:
                        delta = bytes_done - slot.last_bytes
                        slot.speed = (delta / elapsed) if delta > 0 else 0.0
                        slot.last_bytes = bytes_done
                        slot.last_when = now
                    speed = slot.speed
                entries.append(
                    ThreadProgress(
                        thread_id=slot.ident,
                        name=slot.name,
                        status=slot.status,
                        segment=segment_index,
                        start=start,
                        end=end,
                        downloaded=current,
                        total=segment_total,
                        bytes_done=bytes_done,
                        segments_done=slot.segments_done,
                        retries=segment.retries if segment is not None else 0,
                        speed=speed,
                        error=str(slot.error) if slot.error is not None else None,
                    )
                )

        downloaded = self._downloaded_total()
        return ThreadProgressSnapshot(
            url=self.url,
            filename=self.filename or self.url,
            status=self._status,
            downloaded=downloaded,
            total=self._total_size,
            speed=self._speed,
            elapsed=now - self._started,
            threads=entries,
            timestamp=time.time(),
            segments=self._segment_details(),
            redirects=self._redirects,
            retries=self._retries,
            resume_bytes=sum(segment.downloaded for segment in self._segments),
            reassignments=self._reassignments,
            final_url=self.final_url,
        )

    def _segment_details(self) -> list[dict[str, Any]]:
        """Return a serialisable per-segment progress list."""
        details: list[dict[str, Any]] = []
        for segment in list(self._segments):
            length = segment.length
            if length is None:
                percent = 100.0 if segment.completed else 0.0
            elif length == 0:
                percent = 100.0
            else:
                percent = round(min(segment.downloaded, length) / length * 100.0, 1)
            details.append(
                {
                    "index": segment.index,
                    "start": segment.start,
                    "end": segment.end,
                    "downloaded": segment.downloaded,
                    "total": length,
                    "percent": percent,
                    "completed": segment.completed,
                    "retries": segment.retries,
                    "status": "downloaded" if segment.completed else segment.status,
                }
            )
        return details

    def detail(self) -> dict[str, Any]:
        """Return a serialisable snapshot including segments and policy."""
        payload = self.thread_progress().as_dict()
        payload["policy"] = {
            "thread_mode": self.cfg.thread_mode,
            "min_threads": self.cfg.min_threads,
            "max_threads": self.cfg.max_threads,
            "stall_timeout_ms": self.cfg.stall_timeout_ms or self.cfg.timeout_ms,
            "refresh_timeout_ms": self.cfg.refresh_timeout_ms or self.cfg.timeout_ms,
            "reassign_at": self.cfg.reassign_at,
        }
        payload["status_detail"] = self._status
        return payload

    def _set_thread_status(self, slot: _ThreadSlot, status: str) -> None:
        """
        Update one worker's status under the thread lock.

        Args:
            slot (_ThreadSlot): 线程进度槽位。English: per-thread progress slot.
            status (str): 任务或线程状态。English: job or thread status.
        """
        with self._threads_lock:
            slot.status = status

    def _begin_thread_segment(self, slot: _ThreadSlot, segment: Segment) -> None:
        """
        Attach a segment to a worker and mark it downloading.

        Args:
            slot (_ThreadSlot): 线程进度槽位。English: per-thread progress slot.
            segment (Segment): 下载分片对象。English: download segment object.
        """
        with self._threads_lock:
            slot.segment = segment
            slot.status = "downloading"
            slot.error = None

    def _end_thread_segment(self, slot: _ThreadSlot, segment: Segment) -> None:
        """
        Detach a finished segment and account for its bytes.

        Args:
            slot (_ThreadSlot): 线程进度槽位。English: per-thread progress slot.
            segment (Segment): 下载分片对象。English: download segment object.
        """
        with self._threads_lock:
            if segment.completed:
                length = segment.length
                slot.completed_bytes += length if length is not None else segment.downloaded
                slot.segments_done += 1
            slot.segment = None
            slot.status = "waiting"

    def _mark_thread_error(self, slot: _ThreadSlot, error: BaseException) -> None:
        """
        Record a worker failure and mark it cancelled or errored.

        Args:
            slot (_ThreadSlot): 线程进度槽位。English: per-thread progress slot.
            error (BaseException): 错误对象；为空表示无错误。English: error object; empty means no error.
        """
        with self._threads_lock:
            slot.error = error
            slot.status = "cancelled" if isinstance(error, DownloadCancelled) else "error"

    # --------------------------------------------------------------- preparing
    def _prepare(self) -> None:
        """Probe the source and lay out destination, part dir and segment plan."""
        self._emit("probing", force=True)
        info = self._probe_with_retry()
        self.info = info
        self.filename = info.filename or "download"
        self.final_url = info.final_url
        self.etag = info.etag
        self.last_modified = info.last_modified
        self._redirects = info.redirects
        self._total_size = info.size
        self.dest = resolve_dest(self.cfg.dest, self.cfg, self.filename)
        self.filename = self.dest.name
        self._tmp_path = self.dest.parent / f".{self.dest.name}.segpull.tmp"
        self.log.info(
            "Source: %s | size=%s | ranges=%s | filename=%s",
            info.final_url,
            info.size if info.size is not None else "unknown",
            info.supports_ranges,
            self.filename,
        )

        if self.dest.exists() and not self.cfg.overwrite and self.cfg.skip_existing:
            if self._existing_is_complete():
                self._skipped = True
                self.log.info("Skipping existing complete file: %s", self.dest)
                self._emit("skipped", force=True)
                return

        if self.dest.exists() and self.cfg.overwrite:
            try:
                self.dest.unlink()
            except FileNotFoundError:
                pass

        try:
            self.dest.parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise DownloadFailedError(
                f"cannot create destination directory {self.dest.parent}: {exc}",
                url=self.url,
                cause=exc,
            ) from exc
        if self.cfg.part_dir is not None:
            self._part_dir = Path(self.cfg.part_dir)
            self._part_dir_is_default = False
        else:
            self._part_dir = self.dest.parent / f".{self.dest.name}.parts"
            self._part_dir_is_default = True
        self._prepare_part_dir()
        self._state_file = state_path(self._part_dir, self.filename)

        self._segments = self._plan_segments()
        self._load_or_reset_resume()
        self._ensure_disk_space()
        self._plan_threads()
        self._save_state(force=True)
        self.log.info(
            "Plan: %d segment(s), %d thread(s), part_dir=%s",
            len(self._segments),
            self._desired,
            self._part_dir,
        )

    def _prepare_part_dir(self) -> None:
        """Create the parts directory, translating occupancy/permission errors."""
        assert self._part_dir is not None
        path = self._part_dir
        try:
            if path.exists() and not path.is_dir():
                raise PartsDirOccupiedError(
                    f"parts path is occupied by a non-directory: {path}",
                    path=str(path),
                )
            path.mkdir(parents=True, exist_ok=True)
        except PartsDirOccupiedError:
            raise
        except FileExistsError as exc:
            raise PartsDirOccupiedError(
                f"parts path is occupied: {path}",
                path=str(path),
            ) from exc
        except OSError as exc:
            if exc.errno in (errno.ENOSPC, errno.EDQUOT):
                raise DiskSpaceInsufficientError(
                    0,
                    0,
                    path=str(path),
                    message=f"no space left while creating parts directory {path}: {exc}",
                    details={"errno": exc.errno, "error": str(exc)},
                ) from exc
            if path.exists() and not path.is_dir():
                raise PartsDirOccupiedError(
                    f"parts path is occupied: {path}",
                    path=str(path),
                ) from exc
            raise PartsDirCreateError(
                f"cannot create parts directory {path}: {exc}",
                path=str(path),
                details={"errno": exc.errno, "error": str(exc)},
            ) from exc
        if not path.is_dir():
            raise PartsDirOccupiedError(
                f"parts path is not a directory: {path}",
                path=str(path),
            )

    def _ensure_disk_space(self) -> None:
        """Fail early when known remaining bytes exceed the parts filesystem free space."""
        if self._part_dir is None or self._total_size is None:
            return
        remaining = self._total_size
        for segment in self._segments:
            length = segment.length
            if length is not None:
                remaining -= min(segment.downloaded, length)
        remaining = max(0, remaining)
        if remaining == 0:
            return
        try:
            free = shutil.disk_usage(self._part_dir).free
        except OSError:
            return
        if remaining > free:
            raise DiskSpaceInsufficientError(
                remaining,
                free,
                path=str(self._part_dir),
            )

    def _probe_with_retry(self) -> SourceInfo:
        """Probe with bounded backoff until it succeeds, fails or is cancelled."""
        attempt = 0
        while True:
            if self._cancel_requested():
                raise DownloadCancelled("cancelled before probing")
            try:
                return probe(self.url, self.cfg, opener=self._opener)
            except ProbeError as exc:
                if not exc.retryable or attempt >= self.cfg.max_retries:
                    raise
                attempt += 1
                self._retries += 1
                delay = self._backoff_delay(attempt)
                self._status = "retrying"
                self._emit(force=True)
                self.log.warning(
                    "Probe attempt %d/%d failed (%s); retrying in %.2fs",
                    attempt,
                    self.cfg.max_retries,
                    exc,
                    delay,
                )
                if self._stop.wait(delay):
                    raise DownloadCancelled("cancelled during probe retry")
                self._status = "probing"

    def _existing_is_complete(self) -> bool:
        """Check the existing destination against size and expected hash."""
        assert self.dest is not None
        try:
            stat = self.dest.stat()
        except OSError:
            return False
        if not self.dest.is_file():
            return False
        if self.info is None or self.info.size is None:
            if self.cfg.expected_hash:
                digest = self._hash_file(self.dest)
                if hmac.compare_digest(digest, self.cfg.expected_hash):
                    self._checksum = digest
                    return True
            return False
        if stat.st_size != self.info.size:
            return False
        if self.cfg.expected_hash:
            digest = self._hash_file(self.dest)
            if not hmac.compare_digest(digest, self.cfg.expected_hash):
                self.log.warning("Existing file has an unexpected checksum; it will be downloaded again")
                return False
            self._checksum = digest
        elif self.cfg.verify:
            self._checksum = self._hash_file(self.dest)
        return True

    def _plan_segments(self) -> list[Segment]:
        """Split the remote size into contiguous byte ranges within chunk limits."""
        assert self.info is not None
        size = self.info.size
        if size == 0:
            return []
        if size is None or not self.info.supports_ranges:
            end = size - 1 if size is not None else None
            return [Segment(0, 0, end)]
        chunk = int(self.cfg.chunk_size)
        if size > chunk * self.cfg.max_segments:
            chunk = math.ceil(size / self.cfg.max_segments)
        if self.cfg.segment_scheduler is not None:
            try:
                custom = self.cfg.segment_scheduler(size, chunk, self.cfg.max_segments)
                ranges = sorted((int(start), int(end)) for start, end in custom)
                covered = bool(ranges) and ranges[0][0] == 0 and ranges[-1][1] == size - 1
                contiguous = all(
                    ranges[index][1] + 1 == ranges[index + 1][0]
                    for index in range(len(ranges) - 1)
                )
                if ranges and covered and contiguous and all(
                    0 <= start <= end < size for start, end in ranges
                ):
                    return [
                        Segment(index, start, end)
                        for index, (start, end) in enumerate(ranges)
                    ]
                self.log.warning("segment_scheduler returned invalid ranges; using default")
            except Exception as exc:  # noqa: BLE001 - plugin must not break downloads
                self.log.warning("segment_scheduler failed (%s); using default", exc)
        count = math.ceil(size / chunk)
        segments: list[Segment] = []
        start = 0
        for index in range(count):
            end = min(size - 1, start + chunk - 1)
            segments.append(Segment(index, start, end))
            start = end + 1
        return segments

    def _load_or_reset_resume(self) -> None:
        """Restore compatible saved state or clear the stale part files."""
        if not self.cfg.resume or self.cfg.overwrite or not self._segments:
            self._clear_parts()
            return
        assert self._state_file is not None
        state = load_state(self._state_file)
        if state is not None and self._state_compatible(state):
            self._apply_state(state)
            resumed = sum(seg.downloaded for seg in self._segments)
            if resumed:
                self.log.info(
                    "Resuming: %s bytes already on disk (%.1f%%)",
                    resumed,
                    100.0 * resumed / (self._total_size or 1),
                )
        else:
            if state is not None:
                self.log.warning("Ignoring incompatible resume state: %s", self._state_file)
            self._clear_parts()

    def _state_compatible(self, state: dict[str, Any]) -> bool:
        """
        Return whether a persisted state matches this source and plan.

        Args:
            state (dict[str, Any]): 断点续传状态字典。English: resume state mapping.
        """
        if self.dest is None or self.info is None:
            return False
        if state.get("filename") != self.filename:
            return False
        try:
            if not same_dest(state.get("dest", ""), self.dest):
                return False
        except (TypeError, ValueError):
            return False
        if state.get("total_size") != self.info.size:
            return False
        stored_segments = state.get("segments")
        if not isinstance(stored_segments, list) or len(stored_segments) != len(self._segments):
            return False
        for stored, seg in zip(stored_segments, self._segments):
            if not isinstance(stored, dict):
                return False
            if stored.get("start") != seg.start or stored.get("end") != seg.end:
                return False
        stored_etag = state.get("etag")
        if stored_etag and self.etag and self._etag_key(stored_etag) != self._etag_key(self.etag):
            return False
        stored_modified = state.get("last_modified")
        if (
            stored_modified
            and self.last_modified
            and not stored_etag
            and stored_modified != self.last_modified
        ):
            return False
        return True

    def _apply_state(self, state: dict[str, Any]) -> None:
        """
        Seed each segment's progress from its existing part file size.

        Args:
            state (dict[str, Any]): 断点续传状态字典。English: resume state mapping.
        """
        assert self._part_dir is not None
        for seg, stored in zip(self._segments, state.get("segments", [])):
            path = part_path(self._part_dir, self.filename, seg.index)
            try:
                actual = path.stat().st_size
            except OSError:
                actual = 0
            length = seg.length
            if length is not None:
                if actual > length:
                    self._truncate(path, length)
                    actual = length
                seg.downloaded = actual
                seg.completed = actual == length
            else:
                seg.downloaded = actual

    def _pending_segments(self) -> list[Segment]:
        """Return the segments that still need work."""
        return [segment for segment in self._segments if not segment.completed]

    def _plan_threads(self) -> None:
        """Choose the initial and maximum worker counts for the configured mode."""
        pending = self._pending_segments()
        available = max(1, len(pending))
        if not self._segments or not self.supports_ranges:
            self._desired = 1
            self._target = 1
            return
        if self.cfg.thread_mode == "fixed":
            requested = self.cfg.threads
            target = requested
        elif self.cfg.thread_mode == "dynamic":
            requested = self.cfg.min_threads
            target = self.cfg.max_threads
        else:  # custom
            context = ThreadContext(
                url=self.url,
                filename=self.filename,
                total_size=self._total_size,
                supports_ranges=self.supports_ranges,
                config=self.cfg,
            )
            try:
                requested = int(self.cfg.thread_rule(context))  # type: ignore[misc]
            except Exception as exc:  # noqa: BLE001
                raise SegpullError(f"custom thread_rule failed: {exc}") from exc
            target = requested
        requested = max(1, min(int(requested), self.cfg.max_threads, available))
        target = max(requested, min(int(target), self.cfg.max_threads, available))
        self._desired = requested
        self._target = target

    @property
    def supports_ranges(self) -> bool:
        """Return whether the source can serve ranges and has a known size."""
        return bool(self.info and self.info.supports_ranges and self._total_size is not None)

    # ------------------------------------------------------------------ download
    def _download_data(self) -> None:
        """Run download rounds, falling back to one stream if ranges are rejected."""
        while True:
            self._prepare_round()
            self._run_round()
            if self._error is not None:
                if isinstance(self._error, RangeNotSupported) and self.supports_ranges:
                    self._fallback_to_single_stream()
                    continue
                raise self._error
            if self._cancel_requested():
                raise DownloadCancelled("download cancelled")
            incomplete = [seg for seg in self._segments if not seg.completed]
            if incomplete:
                raise IncompleteDownloadError(
                    f"{len(incomplete)} segment(s) were not completed"
                )
            return

    def _prepare_round(self) -> None:
        """Reset per-round worker state and re-plan the thread count."""
        with self._threads_lock:
            self._thread_slots.clear()
        self._stop.clear()
        self._error = None
        self._pending = queue.Queue()
        for seg in self._segments:
            if not seg.completed:
                self._pending.put(seg.index)
        self._active = 0
        self._auto_reassigned = False
        self._reassign_event.clear()
        for seg in self._segments:
            if not seg.completed:
                seg.status = "pending"
        self._plan_threads()
        self._samples.clear()
        self._speed = 0.0
        self._last_tick = time.monotonic()
        self._status = "downloading"

    def _run_round(self) -> None:
        """Spawn workers and tick progress until the current round drains."""
        if self._pending.empty():
            return
        for _ in range(self._desired):
            self._spawn_worker()
        last_scale = time.monotonic()
        best_speed = 0.0
        while True:
            with self._cv:
                if self._active == 0:
                    break
                self._cv.wait(timeout=0.1)
            self._tick()
            self._maybe_reassign()
            if self._cancel_event is not None and self._cancel_event.is_set() and not self._stop.is_set():
                self._set_error(DownloadCancelled("download cancelled"))
            if self.cfg.thread_mode == "dynamic" and not self._stop.is_set():
                now = time.monotonic()
                if now - last_scale >= self.cfg.scale_interval:
                    best_speed = self._maybe_scale(best_speed)
                    last_scale = now

    def request_reassign(self) -> bool:
        """Ask the coordinator to redistribute remaining work to more workers."""
        if self._done or self._stop.is_set():
            return False
        self._reassign_event.set()
        return True

    def _maybe_reassign(self) -> None:
        """Apply a manual or progress-triggered reassignment policy."""
        if not self.supports_ranges or self._stop.is_set():
            return
        total = self._total_size
        downloaded = self._downloaded_total()
        fraction = (downloaded / total) if total else None
        manual = self._reassign_event.is_set()
        if not manual:
            if (
                self.cfg.reassign_at <= 0
                or self._auto_reassigned
                or fraction is None
                or fraction < self.cfg.reassign_at
                or self._pending.empty()
            ):
                return
            self._auto_reassigned = True
        self._reassign_event.clear()
        reason = "manual" if manual else "progress"
        requested = self._desired
        if self.cfg.reassign_func is not None:
            context = ReassignContext(
                url=self.url,
                filename=self.filename,
                total_size=total,
                downloaded=downloaded,
                fraction=fraction,
                threads=self._desired,
                reason=reason,
                config=self.cfg,
            )
            try:
                decision = self.cfg.reassign_func(context)
                if decision is not None:
                    requested = max(self.cfg.min_threads, min(self.cfg.max_threads, int(decision)))
            except Exception as exc:  # noqa: BLE001 - plugin boundary
                self.log.warning("reassign_func failed: %s", exc)
        with self._cv:
            self._desired = max(self.cfg.min_threads, min(self.cfg.max_threads, requested))
            self._target = max(self._target, self._desired)
        self._reassignments += 1
        self.log.info(
            "Reassigned remaining work at %.1f%% (%s), target=%d threads",
            (fraction or 0.0) * 100.0,
            reason,
            self._desired,
        )
        for _ in range(max(0, self._desired - self._active)):
            if self._pending.empty():
                break
            self._spawn_worker()

    def _maybe_scale(self, best_speed: float) -> float:
        """
        Adjust the worker count from measured speed and return the best speed.

        Args:
            best_speed (float): 当前观察到的最佳速度（字节/秒）。English: best observed speed in bytes per second.
        """
        speed = self._speed
        if self._desired > self.cfg.min_threads and speed < best_speed * 0.7:
            with self._cv:
                self._desired = max(self.cfg.min_threads, self._desired - 1)
            self.log.debug("Dynamic threads: down to %d", self._desired)
        elif self._desired < self._target and self._pending.qsize() > 0:
            if best_speed <= 0 or speed > best_speed * 1.03:
                with self._cv:
                    self._desired = min(self._target, self._desired + 1)
                self._spawn_worker()
                self.log.debug("Dynamic threads: up to %d", self._desired)
        if speed > best_speed:
            best_speed = speed
        return best_speed

    def _spawn_worker(self) -> None:
        """Start one worker thread if the stop signal and caps allow it."""
        with self._cv:
            if self._stop.is_set() or self._active >= self.cfg.max_threads:
                return
            if len(self._workers) > 256:  # safety valve
                return
            self._active += 1
            self._max_active = max(self._max_active, self._active)
        worker_name = f"segpull-{self.filename[:20]}-{len(self._workers)}"
        thread = WorkerThread(
            target=lambda: self._worker_main(worker_name),
            name=worker_name,
            daemon=True,
        )
        try:
            thread.start()
        except BaseException:
            with self._cv:
                self._active -= 1
                self._cv.notify_all()
            raise
        with self._cv:
            self._workers.append(thread)

    def _worker_main(self, name: str | None = None) -> None:
        """
        Consume pending segments, reporting progress and errors for one worker.

        Args:
            name (str | None, optional): 名称。English: name. 默认：``None``；default: ``None``.
        """
        current = threading.current_thread()
        slot = _ThreadSlot(
            name=name or current.name,
            ident=current.ident if name is None else None,
        )
        with self._threads_lock:
            self._thread_slots.append(slot)
        try:
            while not self._stop.is_set():
                if self._cancel_requested():
                    raise DownloadCancelled("download cancelled")
                if self._should_shrink():
                    return
                try:
                    index = self._pending.get_nowait()
                except queue.Empty:
                    return
                segment = self._segments[index]
                if segment.completed:
                    continue
                self._begin_thread_segment(slot, segment)
                try:
                    self._download_segment(segment, slot)
                finally:
                    self._end_thread_segment(slot, segment)
            self._set_thread_status(slot, "finished")
        except Exception as exc:  # noqa: BLE001 - propagated through coordinator
            self._mark_thread_error(slot, exc)
            self._set_error(exc)
        finally:
            with self._threads_lock:
                if slot.status == "waiting":
                    slot.status = "finished"
            with self._cv:
                self._active -= 1
                self._cv.notify_all()

    def _should_shrink(self) -> bool:
        """Return whether a worker should exit because the desired count dropped."""
        with self._cv:
            return self._active > self._desired

    def _download_segment(self, segment: Segment, slot: _ThreadSlot | None = None) -> None:
        """
        Fetch one segment into its part file, retrying transient failures.

        Args:
            segment (Segment): 下载分片对象。English: download segment object.
            slot (_ThreadSlot | None, optional): 线程进度槽位。English: per-thread progress slot. 默认：``None``；default: ``None``.
        """
        assert self._part_dir is not None
        path = part_path(self._part_dir, self.filename, segment.index)
        length = segment.length
        offset = self._reconcile_part(segment, path)
        if length is not None and offset >= length:
            segment.downloaded = length
            segment.completed = True
            return

        attempt = 0
        while True:
            if self._cancel_requested():
                raise DownloadCancelled("download cancelled")
            try:
                self._status = "downloading"
                segment.status = "downloading"
                if slot is not None:
                    self._set_thread_status(slot, "downloading")
                self._fetch(segment, offset, path)
                actual = path.stat().st_size if path.exists() else 0
                if length is not None:
                    if actual != length:
                        raise IncompleteDownloadError(
                            f"segment {segment.index}: expected {length} bytes, got {actual}"
                        )
                    segment.downloaded = length
                else:
                    segment.downloaded = actual
                    segment.end = actual - 1 if actual else 0
                    self._total_size = actual
                segment.completed = True
                segment.status = "downloaded"
                self._save_state(force=True)
                return
            except (DownloadCancelled, RangeNotSupported, SourceChangedError):
                segment.status = "cancelled"
                raise
            except Exception as exc:  # noqa: BLE001
                if not self._is_retryable(exc):
                    raise
                attempt += 1
                self._retries += 1
                segment.retries += 1
                segment.status = "retrying"
                if self.cfg.max_retries and attempt > self.cfg.max_retries:
                    raise RetryLimitExceeded(
                        f"segment {segment.index} failed after {attempt} attempts: {exc}",
                        url=self.url,
                        attempts=attempt,
                        cause=exc,
                    ) from exc
                self._check_retry_rate(segment)
                delay = self._backoff_delay(attempt)
                self._status = "retrying"
                if slot is not None:
                    self._set_thread_status(slot, "retrying")
                self.log.warning(
                    "Segment %d attempt %d/%d failed (%s); retrying in %.2fs",
                    segment.index,
                    attempt,
                    self.cfg.max_retries,
                    exc,
                    delay,
                )
                self._save_state(force=True)
                if self._stop.wait(delay):
                    raise DownloadCancelled("download cancelled")
                if self._cancel_requested():
                    raise DownloadCancelled("download cancelled")
                if is_timeout_error(exc) or is_expired_error(exc) or attempt >= 2:
                    self._refresh_source()
                offset = self._reconcile_part(segment, path)
                if not self.supports_ranges:
                    offset = 0
                    self._truncate(path, 0)

    def _record_response(self, response: Any) -> None:
        """
        Capture the final response URL and the redirect chain.

        Args:
            response (Any): HTTP 响应对象。English: HTTP response object.
        """
        getter = getattr(response, "geturl", None)
        final_url = getter() if callable(getter) else None
        if final_url:
            self.final_url = str(final_url)
        chain = tuple(getattr(self._opener, "segpull_redirects", ()) or ())
        if chain:
            self._redirects = chain

    def _fetch(self, segment: Segment, offset: int, path: Path) -> None:
        """
        Open the right request and stream the body into the part file.

        Args:
            segment (Segment): 下载分片对象。English: download segment object.
            offset (int): 分片内的写入偏移（字节）。English: segment-relative write offset in bytes.
            path (Path): 当前分片的临时分片路径。English: temporary part path for the current segment.
        """
        timeout = self.cfg.timeout_ms / 1000.0
        if not self.supports_ranges or segment.end is None:
            # No byte-range support (or unknown length): one sequential stream.
            headers = build_headers(self.cfg)
            url = self._get_url()
            response = open_url(self._opener, url, headers, timeout)
            self._record_response(response)
            with response:
                status = getattr(response, "status", None)
                if status != 200:
                    raise SegpullError(f"expected HTTP 200, got {status}")
                self._stream_body(response, segment, path, 0, None)
            return

        start = segment.start + offset
        end = segment.end
        headers = request_headers(self.cfg, start=start, end=end)
        url = self._get_url()
        try:
            response = open_url(self._opener, url, headers, timeout)
        except urllib.error.HTTPError as exc:
            if exc.code == 416:
                actual = path.stat().st_size if path.exists() else 0
                if segment.length is not None and actual >= segment.length:
                    return
                raise IncompleteDownloadError(
                    f"server returned 416 for segment {segment.index} at offset {offset}"
                ) from exc
            raise
        self._record_response(response)
        with response:
            status = getattr(response, "status", None)
            if status == 200:
                if len(self._segments) == 1:
                    self.log.warning("Server ignored Range; falling back to a single stream")
                    self._stream_body(response, segment, path, 0, self._total_size)
                    return
                raise RangeNotSupported(
                    f"server ignored Range for segment {segment.index}; falling back"
                )
            if status != 206:
                raise SegpullError(f"unexpected HTTP status {status} for range request")
            content_range = parse_content_range(response.headers.get("Content-Range"))
            if content_range is None:
                raise IncompleteDownloadError("missing or malformed Content-Range header")
            range_start, _range_end, range_total = content_range
            if range_start != start:
                raise IncompleteDownloadError(
                    f"server returned wrong range start {range_start}, expected {start}"
                )
            if (
                range_total is not None
                and self._total_size is not None
                and range_total != self._total_size
            ):
                raise SourceChangedError(
                    f"remote size changed from {self._total_size} to {range_total}"
                )
            remaining = segment.end - start + 1
            self._stream_body(response, segment, path, offset, remaining)

    def _stream_body(
        self,
        response: http.client.HTTPResponse,
        segment: Segment,
        path: Path,
        offset: int,
        expected_bytes: int | None,
    ) -> None:
        """
        Copy an HTTP body into the part file, throttling and saving state.

        Args:
            response (http.client.HTTPResponse): HTTP 响应对象。English: HTTP response object.
            segment (Segment): 下载分片对象。English: download segment object.
            path (Path): 当前分片的目标写入路径。English: part path to write the response body into.
            offset (int): 分片内的写入偏移（字节）。English: segment-relative write offset in bytes.
            expected_bytes (int | None): 本次响应期望写入的字节数。English: number of bytes expected from this response.
        """
        read_size = max(1, int(self.cfg.read_size))
        remaining = expected_bytes
        stream_timeout_ms = self.cfg.stall_timeout_ms or self.cfg.timeout_ms
        if self.cfg.low_speed_limit > 0:
            # A silent socket never runs the window check below; cap the read
            # timeout so a zero-byte stall is noticed within low_speed_time.
            stream_timeout_ms = min(
                stream_timeout_ms,
                max(100, int(self.cfg.low_speed_time * 1000)),
            )
        stall_seconds = stream_timeout_ms / 1000.0
        try:
            raw = getattr(getattr(response, "fp", None), "raw", None)
            sock = getattr(raw, "_sock", None)
            if sock is not None:
                sock.settimeout(max(0.05, stall_seconds))
        except OSError:
            pass
        mode = "r+b" if path.exists() else "w+b"
        with path.open(mode) as handle:
            handle.seek(offset)
            handle.truncate(offset)
            last_flush = time.monotonic()
            speed_window_start = time.monotonic()
            speed_window_bytes = 0
            while remaining is None or remaining > 0:
                if self._stop.is_set() or self._cancel_requested():
                    raise DownloadCancelled("download cancelled")
                amount = read_size if remaining is None else min(read_size, remaining)
                if self._limiter is not None:
                    self._limiter.wait(amount)
                data = response.read(amount)
                if not data:
                    break
                if remaining is not None:
                    data = data[:remaining]
                handle.write(data)
                offset += len(data)
                if remaining is not None:
                    remaining -= len(data)
                segment.downloaded = offset
                now = time.monotonic()
                speed_window_bytes += len(data)
                if self.cfg.low_speed_limit > 0 and now - speed_window_start >= self.cfg.low_speed_time:
                    window_elapsed = max(1e-6, now - speed_window_start)
                    window_speed = speed_window_bytes / window_elapsed
                    if window_speed < self.cfg.low_speed_limit:
                        raise NetworkTimeoutError(
                            f"speed {window_speed:.0f} B/s stayed below "
                            f"{self.cfg.low_speed_limit} B/s for {window_elapsed:.1f}s "
                            f"in segment {segment.index}",
                            details={
                                "speed": int(window_speed),
                                "limit": self.cfg.low_speed_limit,
                                "seconds": round(window_elapsed, 3),
                                "segment": segment.index,
                            },
                        )
                    speed_window_start = now
                    speed_window_bytes = 0
                if now - last_flush >= 0.5:
                    handle.flush()
                    last_flush = now
                self._save_state()
            handle.flush()
        if remaining is not None and remaining > 0:
            raise IncompleteDownloadError(
                f"connection ended early: {remaining} byte(s) missing in segment {segment.index}"
            )

    def _reconcile_part(self, segment: Segment, path: Path) -> int:
        """
        Trim an oversized part file and return the offset to resume from.

        Args:
            segment (Segment): 下载分片对象。English: download segment object.
            path (Path): 分片文件路径。English: part file path.
        """
        try:
            actual = path.stat().st_size
        except OSError:
            return 0
        length = segment.length
        if length is not None and actual > length:
            self._truncate(path, length)
            actual = length
        segment.downloaded = actual
        return actual

    # ------------------------------------------------------------------ refresh
    def _refresh_source(self) -> None:
        """Re-probe the URL, optionally via ``url_refresher``, and detect changes."""
        now = time.monotonic()
        with self._refresh_lock:
            if now - self._last_refresh < self.cfg.refresh_interval:
                return
            self._last_refresh = now
        self.log.info("Refreshing source URL after a stall/expired link")
        if self.cfg.url_refresher is not None:
            try:
                refreshed = self.cfg.url_refresher(self.url)
            except Exception as exc:  # noqa: BLE001 - user callback boundary
                self.log.warning("url_refresher failed: %s", exc)
            else:
                if refreshed and str(refreshed) != self.url:
                    self.log.info("Using refreshed URL from url_refresher")
                    self.url = str(refreshed)
                    self.final_url = self.url
        probe_config = self.cfg
        if self.cfg.refresh_timeout_ms > 0:
            probe_config = self.cfg.copy(timeout_ms=self.cfg.refresh_timeout_ms)
        try:
            fresh = probe(self.url, probe_config, opener=self._opener)
        except Exception as exc:  # noqa: BLE001 - refresh is best effort
            self.log.warning("Could not refresh source URL: %s", exc)
            return
        if self._total_size is not None and fresh.size is not None and fresh.size != self._total_size:
            raise SourceChangedError(
                f"remote size changed from {self._total_size} to {fresh.size} while downloading"
            )
        if self.etag and fresh.etag and self._etag_key(fresh.etag) != self._etag_key(self.etag):
            raise SourceChangedError("remote ETag changed while downloading")
        self.final_url = fresh.final_url
        self._redirects = fresh.redirects or self._redirects
        if fresh.etag:
            self.etag = fresh.etag
        if fresh.last_modified:
            self.last_modified = fresh.last_modified
        self._save_state(force=True)

    def _get_url(self) -> str:
        """Return the most recent URL after redirects or refreshes."""
        return self.final_url or self.url

    # ------------------------------------------------------------------ fallback
    def _fallback_to_single_stream(self) -> None:
        """Collapse the plan to one segment after a Range rejection."""
        self.log.warning("Falling back to a single-stream download")
        self._stop.clear()
        self._clear_parts()
        size = self._total_size
        self._segments = [Segment(0, 0, size - 1 if size is not None else None)]
        if self.info is not None:
            self.info.supports_ranges = False
        self._error = None
        self._samples.clear()
        self._save_state(force=True)

    # ---------------------------------------------------------------- progress
    def _tick(self) -> None:
        """Record a speed sample and emit throttled progress."""
        now = time.monotonic()
        downloaded = self._downloaded_total()
        self._samples.append(_Sample(now, downloaded))
        while len(self._samples) > 1 and now - self._samples[0].when > 2.0:
            self._samples.popleft()
        if len(self._samples) >= 2:
            first, last = self._samples[0], self._samples[-1]
            elapsed = last.when - first.when
            if elapsed > 0.05:
                self._speed = max(0.0, (last.downloaded - first.downloaded) / elapsed)
        self._emit()

    def _downloaded_total(self) -> int:
        """Return the bytes accounted for across all segments."""
        total = 0
        for segment in self._segments:
            length = segment.length
            if segment.completed and length is not None:
                total += length
            elif length is not None:
                total += min(segment.downloaded, length)
            else:
                total += segment.downloaded
        return total

    def _emit(
        self,
        status: str | None = None,
        *,
        force: bool = False,
        error: BaseException | None = None,
        skipped: bool = False,
    ) -> None:
        """
        Build and dispatch a progress snapshot, honouring the emit interval.

        Args:
            status (str | None, optional): 任务或线程状态。English: job or thread status. 默认：``None``；default: ``None``.
            force (bool, optional): 是否立即强制执行。English: whether to force the operation immediately. 默认：``False``；default: ``False``.
            error (BaseException | None, optional): 错误对象；为空表示无错误。English: error object; empty means no error. 默认：``None``；default: ``None``.
            skipped (bool, optional): 是否因目标已存在而跳过。English: whether the target was skipped because it already exists. 默认：``False``；default: ``False``.
        """
        if status is not None:
            self._status = status
        now = time.monotonic()
        status_changed = self._status != self._last_emitted_status
        if not force and not status_changed and now - self._last_emit < self.cfg.progress_interval:
            return
        self._last_emit = now
        self._last_emitted_status = self._status
        downloaded = self._downloaded_total()
        total = self._total_size
        if self._status == "completed" and total is None:
            total = downloaded
        eta: float | None = None
        if total is not None and self._speed > 0:
            eta = max(0.0, (total - downloaded) / self._speed)
        info = ProgressInfo(
            url=self.url,
            filename=self.filename or self.url,
            status=self._status,
            downloaded=downloaded,
            total=total,
            speed=self._speed,
            eta=eta,
            threads=max(self._active, self._max_active if self._done else 0, 1),
            retries=self._retries,
            elapsed=now - self._started,
            dest=self.dest,
            error=error,
            checksum=self._checksum,
            skipped=skipped,
        )
        callback: Callable[[ProgressInfo], None] | None = self.cfg.progress_callback
        if callback is not None:
            try:
                callback(info)
            except BaseException:  # noqa: BLE001 - never let UI break a download
                self.log.exception("progress_callback raised; ignoring")

    # ------------------------------------------------------------------ finalize
    def _finalize(self) -> DownloadResult:
        """Verify part sizes, merge and hash the parts, then clean up on success."""
        assert self.dest is not None and self._part_dir is not None
        self._status = "merging"
        self._emit(force=True)
        self._save_state(force=True)
        try:
            self._verify_part_sizes()
            self._checksum = self._merge_and_verify()
            self._status = "verifying"
            self._emit(force=True)
            self._cleanup_success()
            self._done = True
            self._status = "completed"
            self._emit(force=True)
            assert self._total_size is not None
            self.log.info(
                "Completed %s (%s) in %.2fs",
                self.dest,
                self._checksum or "no checksum",
                time.monotonic() - self._started,
            )
            return self._result()
        except Exception as exc:
            self._cleanup_tmp()
            self._save_state(force=True)
            # Corrupt/complete-looking parts must not poison the next attempt.
            if isinstance(exc, ChecksumMismatchError) or not self.cfg.keep_parts_on_error:
                self._clear_parts()
            raise

    def _finish_empty(self) -> DownloadResult:
        """Write an empty destination file and return its zero-length result."""
        assert self.dest is not None and self._part_dir is not None
        self.dest.parent.mkdir(parents=True, exist_ok=True)
        checksum = None
        if self.cfg.verify or self.cfg.expected_hash:
            checksum = hashlib.new(self.cfg.hash_type).hexdigest()
        if self.cfg.expected_hash and checksum is not None:
            if not hmac.compare_digest(checksum, self.cfg.expected_hash):
                raise ChecksumMismatchError(
                    self.cfg.expected_hash, checksum, algorithm=self.cfg.hash_type
                )
        # Truncate rather than touch: an older, larger file may still exist when
        # skip_existing/overwrite left it in place.
        self.dest.write_bytes(b"")
        self._checksum = checksum
        self._delete_parts()
        self._done = True
        self._total_size = 0
        self._status = "completed"
        self._emit(force=True)
        return self._result()

    def _verify_part_sizes(self) -> None:
        """Raise if any part file is missing or has the wrong size."""
        assert self._part_dir is not None
        for segment in self._segments:
            length = segment.length
            if length is None:
                continue
            path = part_path(self._part_dir, self.filename, segment.index)
            if not path.is_file():
                raise IncompleteDownloadError(f"missing part file: {path}")
            actual = path.stat().st_size
            if actual != length:
                raise IncompleteDownloadError(
                    f"part {path.name} has {actual} bytes, expected {length}"
                )

    def _merge_and_verify(self) -> str | None:
        """Copy ``.part-N`` files into the hidden temp file while hashing, then verify size/checksum."""
        assert self.dest is not None and self._part_dir is not None and self._tmp_path is not None
        compute_hash = self.cfg.verify or bool(self.cfg.expected_hash)
        hasher = hashlib.new(self.cfg.hash_type) if compute_hash else None
        self._cleanup_tmp()

        if len(self._segments) == 1 and self.cfg.delete_parts:
            segment = self._segments[0]
            part = part_path(self._part_dir, self.filename, segment.index)
            if hasher is not None:
                self._hash_into(part, hasher)
            actual_size = part.stat().st_size
            self._check_size(actual_size)
            checksum = hasher.hexdigest() if hasher is not None else None
            self._verify_checksum(checksum)
            self._status = "verifying"
            self._emit(force=True)
            try:
                os.replace(part, self.dest)
            except OSError:
                shutil.copyfile(part, self._tmp_path)
                os.replace(self._tmp_path, self.dest)
            self._checksum = checksum
            return checksum

        assert self._tmp_path is not None
        with self._tmp_path.open("wb") as output:
            for segment in self._segments:
                part = part_path(self._part_dir, self.filename, segment.index)
                with part.open("rb") as source:
                    while True:
                        if self._cancel_requested():
                            raise DownloadCancelled("cancelled while merging parts")
                        chunk = source.read(_MERGE_CHUNK)
                        if not chunk:
                            break
                        output.write(chunk)
                        if hasher is not None:
                            hasher.update(chunk)
            output.flush()
            os.fsync(output.fileno())

        actual_size = self._tmp_path.stat().st_size
        self._check_size(actual_size)
        checksum = hasher.hexdigest() if hasher is not None else None
        self._verify_checksum(checksum)
        os.replace(self._tmp_path, self.dest)
        self._checksum = checksum
        return checksum

    def _hash_into(self, path: Path, hasher: Any) -> None:
        """
        Feed a file's bytes into an existing hash object.

        Args:
            path (Path): 需要计算哈希的文件路径。English: file path to hash.
            hasher (Any): hashlib 哈希对象。English: hashlib hash object.
        """
        with path.open("rb") as handle:
            while True:
                if self._cancel_requested():
                    raise DownloadCancelled("cancelled while hashing")
                chunk = handle.read(_MERGE_CHUNK)
                if not chunk:
                    break
                hasher.update(chunk)

    def _check_size(self, actual: int) -> None:
        """
        Raise if the merged size differs from the probed total.

        Args:
            actual (int): 实际值。English: actual value.
        """
        expected = self._total_size
        if expected is not None and actual != expected:
            raise IncompleteDownloadError(
                f"merged file has {actual} bytes, expected {expected}"
            )

    def _verify_checksum(self, checksum: str | None) -> None:
        """
        Raise when a computed digest differs from the expected hash.

        Args:
            checksum (str | None): 计算得到的校验值。English: computed checksum.
        """
        if self.cfg.expected_hash and checksum is not None:
            if not hmac.compare_digest(checksum, self.cfg.expected_hash):
                raise ChecksumMismatchError(
                    self.cfg.expected_hash, checksum, algorithm=self.cfg.hash_type
                )

    def _hash_file(self, path: Path) -> str:
        """
        Return the configured digest of a file's full contents.

        Args:
            path (Path): 需要计算哈希的文件路径。English: file path to hash.
        """
        hasher = hashlib.new(self.cfg.hash_type)
        with path.open("rb") as handle:
            while True:
                chunk = handle.read(_MERGE_CHUNK)
                if not chunk:
                    break
                hasher.update(chunk)
        return hasher.hexdigest()

    def _result(self, *, skipped: bool = False) -> DownloadResult:
        """
        Build the :class:`DownloadResult` for this task.

        Args:
            skipped (bool, optional): 是否因目标已存在而跳过。English: whether the target was skipped because it already exists. 默认：``False``；default: ``False``.
        """
        size = 0
        if self.dest is not None:
            try:
                size = self.dest.stat().st_size
            except OSError:
                size = self._downloaded_total()
        return DownloadResult(
            url=self.url,
            path=self.dest,
            size=size,
            elapsed=time.monotonic() - self._started,
            retries=self._retries,
            skipped=skipped,
            checksum=self._checksum,
            hash_type=self.cfg.hash_type if (self.cfg.verify or self.cfg.expected_hash) else None,
            threads=max(self._max_active, 1),
            final_url=self.final_url,
            redirects=self._redirects,
        )

    # --------------------------------------------------------------- persistence
    def _save_state(self, *, force: bool = False) -> None:
        """
        Persist resume state, throttled unless ``force`` is set.

        Args:
            force (bool, optional): 是否立即强制执行。English: whether to force the operation immediately. 默认：``False``；default: ``False``.
        """
        if self._part_dir is None or self._state_file is None or self.dest is None:
            return
        now = time.monotonic()
        if not force and now - self._last_state_save < self.cfg.state_flush_interval:
            return
        with self._state_lock:
            if not force and now - self._last_state_save < self.cfg.state_flush_interval:
                return
            state = build_state(
                url=self.url,
                final_url=self.final_url,
                filename=self.filename,
                dest=self.dest,
                total_size=self._total_size,
                etag=self.etag,
                last_modified=self.last_modified,
                chunk_size=self.cfg.chunk_size,
                segments=[
                    {
                        "index": seg.index,
                        "start": seg.start,
                        "end": seg.end,
                        "downloaded": seg.downloaded,
                        "completed": seg.completed,
                    }
                    for seg in self._segments
                ],
                expected_hash=self.cfg.expected_hash,
                hash_type=self.cfg.hash_type,
            )
            try:
                save_state(self._state_file, state)
            except OSError as exc:
                self.log.warning("Could not persist resume state: %s", exc)
            self._last_state_save = now

    def _clear_parts(self) -> None:
        """Delete numbered part files and the state file for this target."""
        if self._part_dir is None:
            return
        prefix = f"{self.filename}.part-"
        try:
            entries = list(self._part_dir.iterdir())
        except OSError:
            return
        for entry in entries:
            if entry.is_file() and entry.name.startswith(prefix):
                suffix = entry.name[len(prefix):]
                if suffix.isdigit():
                    try:
                        entry.unlink()
                    except OSError:
                        pass
        if self._state_file is not None:
            remove_state(self._state_file)

    def _delete_parts(self) -> None:
        """Remove parts, state, and the default part directory when empty."""
        assert self._part_dir is not None and self._state_file is not None
        self._clear_parts()
        remove_state(self._state_file)
        if self._part_dir_is_default:
            try:
                self._part_dir.rmdir()
            except OSError:
                pass

    def _cleanup_success(self) -> None:
        """Delete parts or state after success and remove the temp file."""
        assert self.dest is not None
        if self.cfg.delete_parts:
            self._delete_parts()
        elif self._state_file is not None:
            remove_state(self._state_file)
        self._cleanup_tmp()

    def _cleanup_tmp(self) -> None:
        """Remove the hidden temp file if it exists."""
        if self._tmp_path is None:
            return
        try:
            self._tmp_path.unlink()
        except FileNotFoundError:
            pass
        except OSError:
            pass

    # ------------------------------------------------------------------ errors
    def _set_error(self, exc: BaseException) -> None:
        """
        Record the first worker error and stop the other workers.

        Args:
            exc (BaseException): 捕获到的异常对象。English: captured exception object.
        """
        with self._error_lock:
            if self._error is None:
                self._error = exc
        self._stop.set()

    def _finalize_error(self, exc: BaseException) -> SegpullError:
        """
        Normalise a failure, keep or discard parts, and return the surfaced error.

        Args:
            exc (BaseException): 捕获到的异常对象。English: captured exception object.
        """
        if isinstance(exc, SegpullError):
            error: SegpullError = exc
            if isinstance(exc, ProbeError) and _looks_like_timeout(exc):
                error = NetworkTimeoutError(
                    f"timed out while probing {self.url}: {exc.message}",
                    url=self.url,
                )
            elif (
                isinstance(exc, RetryLimitExceeded)
                and exc.cause is not None
                and _looks_like_timeout(exc.cause)
            ):
                error = NetworkTimeoutError(
                    f"network timed out after {exc.attempts} attempts for {self.url}: "
                    f"{exc.cause}",
                    url=self.url,
                )
        elif is_timeout_error(exc):
            error = NetworkTimeoutError(
                f"network operation timed out for {self.url}: {exc}",
                url=self.url,
            )
        elif isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EDQUOT):
            error = DiskSpaceInsufficientError(
                0,
                0,
                path=str(self._part_dir) if self._part_dir else None,
                message=f"disk full while writing {self.dest}: {exc}",
                details={"errno": exc.errno, "error": str(exc)},
            )
        else:
            error = DownloadFailedError(
                f"{self.url}: {exc!s}", url=self.url, cause=exc
            )
        self._cleanup_tmp()
        if self.cfg.keep_parts_on_error and not isinstance(error, ChecksumMismatchError):
            self._save_state(force=True)
        else:
            # Never leave a state file that claims corrupt parts are complete.
            self._clear_parts()
        return error

    def _cancel_requested(self) -> bool:
        """Return whether the internal stop flag or caller event is set."""
        if self._stop.is_set():
            return True
        return bool(self._cancel_event is not None and self._cancel_event.is_set())

    @staticmethod
    def _etag_key(etag: str) -> str:
        """
        Normalise an ETag by stripping any weak prefix and quotes.

        Args:
            etag (str): HTTP ETag 值。English: HTTP ETag value.
        """
        value = etag.strip()
        if value.startswith("W/"):
            value = value[2:]
        return value.strip('"')

    @staticmethod
    def _truncate(path: Path, size: int) -> None:
        """
        Truncate a file to ``size`` bytes, ignoring filesystem errors.

        Args:
            path (Path): 需要截断的目标文件路径。English: target file path to truncate.
            size (int): 字节大小。English: size in bytes.
        """
        try:
            with path.open("r+b") as handle:
                handle.truncate(size)
        except OSError:
            pass

    @staticmethod
    def _is_retryable(exc: BaseException) -> bool:
        """
        Return whether an exception is worth retrying.

        Args:
            exc (BaseException): 捕获到的异常对象。English: captured exception object.
        """
        if isinstance(exc, (DownloadCancelled, RangeNotSupported, SourceChangedError)):
            return False
        if isinstance(exc, urllib.error.HTTPError):
            code = exc.code
            if code in {408, 425, 429, 401, 403, 410}:
                return True
            return code >= 500
        if isinstance(exc, PermissionError):
            return False
        if isinstance(exc, OSError) and exc.errno in _FATAL_ERRNOS:
            return False
        if isinstance(exc, (http.client.IncompleteRead, ConnectionError, TimeoutError, urllib.error.URLError)):
            return True
        return isinstance(exc, (OSError, SegpullError))

    def _check_retry_rate(self, segment: Segment) -> None:
        """
        Enforce the per-segment retry budget in a rolling one-minute window.

        Args:
            segment (Segment): 正在重试的分片。English: segment being retried.

        Raises:
            RetryLimitExceeded: 一分钟窗口内的重试次数超过配置上限时抛出。
                English: raised when the configured retries-per-minute is exceeded.
        """
        limit = self.cfg.retry_limit_per_minute
        if limit <= 0:
            return
        now = time.monotonic()
        history = self._retry_times.setdefault(segment.index, deque())
        cutoff = now - _RETRY_WINDOW_SECONDS
        while history and history[0] <= cutoff:
            history.popleft()
        if len(history) >= limit:
            raise RetryLimitExceeded(
                f"segment {segment.index} exceeded {limit} retries per minute",
                url=self.url,
                attempts=segment.retries,
            )
        history.append(now)

    def _backoff_delay(self, attempt: int) -> float:
        """
        Return the jittered exponential backoff for an attempt number.

        Args:
            attempt (int): 当前重试次数，从 1 开始。English: current retry attempt, starting at 1.
        """
        base = self.cfg.retry_backoff * (2 ** max(0, attempt - 1))
        delay = min(base, self.cfg.retry_backoff_max)
        if self.cfg.retry_jitter:
            delay *= 1.0 + random.uniform(-self.cfg.retry_jitter, self.cfg.retry_jitter)
        return max(0.0, delay)


class Downloader:
    """Download one or more URLs with a shared default configuration.

    Examples
    --------
    >>> from segpull import Downloader
    >>> downloader = Downloader()
    >>> result = downloader.download("https://example.com/file.bin", threads=8)
    """

    def __init__(self, config: DownloadConfig | None = None) -> None:
        """
        Store the default config and the lifecycle/progress locks.

        Args:
            config (DownloadConfig | None, optional): 下载配置对象。English: download configuration object. 默认：``None``；default: ``None``.
        """
        self.config = config or DownloadConfig.load()
        self._lifecycle_lock = threading.Lock()
        self._active_task: _Task | None = None
        self._last_thread_progress: ThreadProgressSnapshot | None = None
        self._last_detail: dict[str, Any] | None = None

    def download(
        self,
        url: str,
        dest: str | Path | None = None,
        *,
        progress: Callable[[ProgressInfo], None] | None = None,
        expected_hash: str | None = None,
        on_error: Callable[[SegpullError], Any] | None = None,
        **overrides: Any,
    ) -> DownloadResult:
        """
        Download ``url`` and return a :class:`DownloadResult`.

        ``overrides`` are :class:`DownloadConfig` field values and take
        precedence over the downloader's default config.

        Args:
            url (str): 下载地址。English: download URL.
            dest (str | Path | None, optional): 目标文件或目录；为空时使用默认目录。English: destination file or directory; defaults to the configured directory. 默认：``None``；default: ``None``.
            progress (Callable[[ProgressInfo], None] | None, optional): 进度回调，接收 ProgressInfo。English: progress callback receiving a ProgressInfo. 默认：``None``；default: ``None``.
            expected_hash (str | None, optional): 期望的校验值；为空时不校验。English: expected checksum; empty disables verification. 默认：``None``；default: ``None``.
            on_error (Callable[[SegpullError], Any] | None, optional): 自定义错误处理；返回 True 或 DownloadResult 表示已处理。English: custom error handler; return True or a DownloadResult to suppress the raise. 默认：``None``；default: ``None``.
            **overrides (Any, optional): 覆盖 DownloadConfig 字段的额外参数。English: extra DownloadConfig field overrides. 默认：空字典；default: empty mapping.
        """

        changes: dict[str, Any] = dict(overrides)
        if dest is not None:
            changes["dest"] = dest
        if progress is not None:
            changes["progress_callback"] = progress
        if expected_hash is not None:
            changes["expected_hash"] = expected_hash
        if on_error is not None:
            changes["on_error"] = on_error
        try:
            config = self.config.copy(**changes) if changes else self.config
        except SegpullError as exc:
            handler = on_error if callable(on_error) else self.config.on_error
            handled = _call_error_handler(
                handler,
                exc,
                url=url,
                dest=Path(dest) if dest is not None else None,
            )
            if handled is not None:
                return handled
            raise
        task = _Task(url, config)
        with self._lifecycle_lock:
            self._active_task = task
            self._last_thread_progress = None
            self._last_detail = None
        try:
            return task.run()
        finally:
            try:
                snapshot = task.thread_progress()
                detail = task.detail()
            except Exception:  # noqa: BLE001 - never mask the download result
                snapshot = None
                detail = None
            with self._lifecycle_lock:
                if self._active_task is task:
                    self._last_thread_progress = snapshot
                    self._last_detail = detail
                    self._active_task = None

    def thread_progress(self) -> ThreadProgressSnapshot:
        """Read per-thread progress while :meth:`download` runs.

        Call it from a different thread than the one executing
        :meth:`download`::

            downloader = Downloader()
            worker = threading.Thread(target=downloader.download, args=(url,))
            worker.start()
            while worker.is_alive():
                snapshot = downloader.thread_progress()
                for item in snapshot.threads:
                    print(item.name, item.segment, item.percent)

        Before a download starts the returned snapshot has ``status="idle"``;
        after it finishes the last snapshot is kept so the completed worker
        states can still be inspected.
        """

        with self._lifecycle_lock:
            task = self._active_task
            last = self._last_thread_progress
        if task is not None:
            return task.thread_progress()
        if last is not None:
            return last
        return ThreadProgressSnapshot()

    def detail(self) -> dict[str, Any]:
        """Return per-segment detail for the active or most recent download."""
        with self._lifecycle_lock:
            task = self._active_task
            last = self._last_detail
        if task is not None:
            return task.detail()
        if last is not None:
            return dict(last)
        return ThreadProgressSnapshot().as_dict()

    def reassign(self) -> bool:
        """Manually redistribute the active download's remaining segments."""
        with self._lifecycle_lock:
            task = self._active_task
        return task.request_reassign() if task is not None else False

    def download_many(self, urls: list[str], **kwargs: Any) -> list[DownloadResult]:
        """
        Convenience wrapper around :class:`segpull.manager.DownloadManager`.

        Args:
            urls (list[str]): 下载地址列表。English: list of download URLs.
            **kwargs (Any, optional): 转发给下载管理器的额外参数。English: extra keyword arguments forwarded to the download manager. 默认：空字典；default: empty mapping.
        """

        from .manager import DownloadManager

        manager = DownloadManager(self.config)
        return manager.download_all(urls, **kwargs)
