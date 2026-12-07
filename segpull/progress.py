"""Progress information and a dependency-free console renderer."""

from __future__ import annotations

import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TextIO


STATUS_LABELS: dict[str, str] = {
    "starting": "starting",
    "probing": "probing",
    "downloading": "downloading",
    "retrying": "retrying",
    "merging": "merging",
    "verifying": "verifying",
    "completed": "completed",
    "skipped": "skipped",
    "error": "error",
    "cancelled": "cancelled",
}


@dataclass
class ThreadProgress:
    """Live progress of one worker thread.

    A worker takes one segment at a time, so ``downloaded`` / ``total`` refer
    to its current segment while ``bytes_done`` is cumulative for that worker.
    """

    thread_id: int | None
    name: str
    status: str = "waiting"
    segment: int | None = None
    start: int | None = None
    end: int | None = None
    downloaded: int = 0
    total: int | None = None
    bytes_done: int = 0
    segments_done: int = 0
    retries: int = 0
    speed: float = 0.0
    error: str | None = None

    @property
    def fraction(self) -> float | None:
        """Return completion of the current segment in [0, 1], or ``None``."""
        if not self.total:
            return None
        return min(1.0, self.downloaded / self.total)

    @property
    def percent(self) -> float | None:
        """Return segment completion as a percentage, or ``None``."""
        fraction = self.fraction
        return fraction * 100.0 if fraction is not None else None

    def as_dict(self) -> dict[str, Any]:
        """Serialise this thread's progress to a JSON-friendly dict."""
        return {
            "thread_id": self.thread_id,
            "name": self.name,
            "status": self.status,
            "segment": self.segment,
            "start": self.start,
            "end": self.end,
            "downloaded": self.downloaded,
            "total": self.total,
            "percent": self.percent,
            "bytes_done": self.bytes_done,
            "segments_done": self.segments_done,
            "retries": self.retries,
            "speed": self.speed,
            "error": self.error,
        }


@dataclass
class ThreadProgressSnapshot:
    """A thread-safe, point-in-time view of all workers for one download."""

    url: str = ""
    filename: str = ""
    status: str = "idle"
    downloaded: int = 0
    total: int | None = None
    speed: float = 0.0
    elapsed: float = 0.0
    threads: list[ThreadProgress] = field(default_factory=list)
    timestamp: float = field(default_factory=time.time)
    segments: list[dict[str, Any]] = field(default_factory=list)
    redirects: tuple[str, ...] = ()
    retries: int = 0
    resume_bytes: int = 0
    reassignments: int = 0
    final_url: str = ""

    @property
    def fraction(self) -> float | None:
        """Return overall completion in [0, 1], or ``None`` when unknown."""
        if not self.total:
            return None
        return min(1.0, self.downloaded / self.total)

    @property
    def percent(self) -> float | None:
        """Return overall completion as a percentage, or ``None``."""
        fraction = self.fraction
        return fraction * 100.0 if fraction is not None else None

    @property
    def active(self) -> bool:
        """Return whether a download is currently running."""

        return self.status not in {"idle", "completed", "cancelled", "error"}

    @property
    def active_threads(self) -> int:
        """Count workers that are downloading or retrying."""
        return sum(1 for thread in self.threads if thread.status in {"downloading", "retrying"})

    def as_dict(self) -> dict[str, Any]:
        """Serialise the snapshot, including nested thread entries."""
        return {
            "url": self.url,
            "filename": self.filename,
            "status": self.status,
            "downloaded": self.downloaded,
            "total": self.total,
            "percent": self.percent,
            "speed": self.speed,
            "elapsed": self.elapsed,
            "active_threads": self.active_threads,
            "timestamp": self.timestamp,
            "final_url": self.final_url,
            "redirects": list(self.redirects),
            "retries": self.retries,
            "resume_bytes": self.resume_bytes,
            "reassignments": self.reassignments,
            "segments": list(self.segments),
            "threads": [thread.as_dict() for thread in self.threads],
        }


@dataclass
class ProgressInfo:
    """Snapshot passed to :attr:`DownloadConfig.progress_callback`."""

    url: str
    filename: str
    status: str
    downloaded: int = 0
    total: int | None = None
    speed: float = 0.0
    eta: float | None = None
    threads: int = 1
    retries: int = 0
    elapsed: float = 0.0
    dest: Path | None = None
    error: BaseException | None = None
    checksum: str | None = None
    skipped: bool = False
    file_index: int = 0
    file_count: int = 1

    @property
    def fraction(self) -> float | None:
        """Return overall completion in [0, 1], or ``None`` when unknown."""
        if not self.total:
            return None
        return min(1.0, self.downloaded / self.total)

    @property
    def percent(self) -> float | None:
        """Return overall completion as a percentage, or ``None``."""
        fraction = self.fraction
        return fraction * 100.0 if fraction is not None else None

    def as_dict(self) -> dict[str, Any]:
        """Serialise the progress snapshot to a JSON-friendly dict."""
        return {
            "url": self.url,
            "filename": self.filename,
            "status": self.status,
            "downloaded": self.downloaded,
            "total": self.total,
            "percent": self.percent,
            "speed": self.speed,
            "eta": self.eta,
            "threads": self.threads,
            "retries": self.retries,
            "elapsed": self.elapsed,
            "dest": str(self.dest) if self.dest else None,
            "checksum": self.checksum,
            "error": str(self.error) if self.error else None,
            "skipped": self.skipped,
            "file_index": self.file_index,
            "file_count": self.file_count,
        }


def format_bytes(value: float | int | None, *, precision: int = 1) -> str:
    """
    Format a byte count with binary units and fixed precision.

    Args:
        value (float | int | None): 待解析或格式化的值。English: value to parse or format.
        precision (int, optional): 保留的小数位数。English: number of decimal places. 默认：``1``；default: ``1``.
    """
    if value is None:
        return "?"
    value = float(value)
    if abs(value) < 1024:
        return f"{int(value)} B"
    for unit in ("KiB", "MiB", "GiB", "TiB"):
        value /= 1024.0
        if abs(value) < 1024:
            return f"{value:.{precision}f} {unit}"
    return f"{value:.{precision}f} PiB"


def format_speed(value: float | None) -> str:
    """
    Format a bytes-per-second rate for the console.

    Args:
        value (float | None): 待解析或格式化的值。English: value to parse or format.
    """
    if not value:
        return "0 B/s"
    return f"{format_bytes(value)}/s"


def format_eta(seconds: float | None) -> str:
    """
    Format seconds as ``MM:SS`` or ``H:MM:SS``, or ``--:--`` when unknown.

    Args:
        seconds (float | None): 秒数；None 表示未知。English: number of seconds; None means unknown.
    """
    if seconds is None or seconds < 0 or seconds != seconds or seconds == float("inf"):
        return "--:--"
    seconds = int(seconds)
    hours, remainder = divmod(seconds, 3600)
    minutes, secs = divmod(remainder, 60)
    if hours:
        return f"{hours:d}:{minutes:02d}:{secs:02d}"
    return f"{minutes:02d}:{secs:02d}"


class ConsoleProgress:
    """A compact one-line progress bar suitable for the CLI.

    The object is callable, so it can be passed directly as
    ``progress_callback``. It is safe to use from one download task at a time;
    the CLI downloads files sequentially.
    """

    def __init__(
        self,
        *,
        stream: TextIO | None = None,
        enabled: bool = True,
        interval: float = 0.1,
        width: int = 32,
        show_threads: bool = True,
    ) -> None:
        """
        Configure the renderer; ``stream`` defaults to stdout.

        Args:
            stream (TextIO | None, optional): 输出文本流。English: text output stream. 默认：``None``；default: ``None``.
            enabled (bool, optional): 是否启用进度输出。English: whether progress output is enabled. 默认：``True``；default: ``True``.
            interval (float, optional): 轮询或刷新间隔（秒）。English: polling or refresh interval in seconds. 默认：``0.1``；default: ``0.1``.
            width (int, optional): 进度条字符宽度。English: progress bar width in characters. 默认：``32``；default: ``32``.
            show_threads (bool, optional): 是否显示线程明细。English: whether to show per-thread details. 默认：``True``；default: ``True``.
        """
        self.stream = stream or sys.stdout
        self.enabled = enabled
        self.interval = interval
        self.width = max(10, width)
        self.show_threads = show_threads
        self._last_render = 0.0
        self._last_status = ""
        self._finished = False
        self._tty = bool(getattr(self.stream, "isatty", lambda: False)())

    def __call__(self, info: ProgressInfo) -> None:
        """
        Render one progress update, throttled unless it is terminal.

        Args:
            info (ProgressInfo): 进度信息对象。English: progress information object.
        """
        if not self.enabled:
            return
        now = time.monotonic()
        terminal = info.status in {"completed", "skipped", "error", "cancelled", "merging", "verifying"}
        if not terminal and now - self._last_render < self.interval:
            return
        self._last_render = now

        if info.status == "completed":
            line = (
                f"[done] {info.filename}  {format_bytes(info.downloaded)}"
                f" in {format_eta(info.elapsed)}  {format_speed(info.speed)}"
            )
            if info.checksum:
                line += f"  {info.checksum[:16]}..."
            self._write_line(line, final=True)
            return
        if info.status == "skipped":
            self._write_line(f"[skip] {info.filename} already exists", final=True)
            return
        if info.status == "cancelled":
            self._write_line(f"[cancel] {info.filename}", final=True)
            return
        if info.status == "error":
            self._write_line(f"[error] {info.filename}: {info.error}", final=True)
            return
        if info.status in {"merging", "verifying"} and self._last_status == info.status:
            return
        if info.status == "probing":
            self._write_line(f"[probe] {info.filename or info.url}", final=False)
            self._last_status = info.status
            return

        percent = info.percent
        if percent is None:
            progress = f"{format_bytes(info.downloaded)}"
            bar = " " * self.width
        else:
            filled = int(self.width * percent / 100.0)
            bar = "#" * filled + "-" * (self.width - filled)
            progress = f"{percent:5.1f}%  {format_bytes(info.downloaded)}/{format_bytes(info.total)}"
        threads = f"  t={info.threads}" if self.show_threads else ""
        retry = f"  retry={info.retries}" if info.retries else ""
        line = (
            f"[{bar}] {progress}  {format_speed(info.speed)}"
            f"  ETA {format_eta(info.eta)}{threads}{retry}"
        )
        self._write_line(line, final=False)
        self._last_status = info.status

    def _write_line(self, line: str, *, final: bool) -> None:
        """
        Write a line, using carriage returns when the stream is a TTY.

        Args:
            line (str): 控制台进度行。English: console progress line.
            final (bool): 是否为最终一次输出。English: whether this is the final output.
        """
        if self._tty:
            self.stream.write("\r" + line + "\x1b[K")
            if final:
                self.stream.write("\n")
        else:
            self.stream.write(line + "\n")
        try:
            self.stream.flush()
        except Exception:  # pragma: no cover - closed stream
            pass


def null_progress(_info: ProgressInfo) -> None:
    """
    A callback that does nothing.

    Args:
        _info (ProgressInfo): 进度信息对象（占位回调未使用）。English: progress information object (unused placeholder).
    """

    return None
