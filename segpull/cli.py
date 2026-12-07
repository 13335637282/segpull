"""Command line interface for segpull."""

from __future__ import annotations

import argparse
import json
import sys
import threading
from pathlib import Path
from typing import Any, Sequence, TextIO

from . import __version__
from ._backend import Thread as WorkerThread
from .config import DownloadConfig
from .downloader import Downloader
from .errors import SegpullError
from .manager import DownloadManager
from .progress import ConsoleProgress, ProgressInfo, format_bytes, format_eta
from .result import DownloadResult


class _BatchProgress:
    """Thread-safe progress printer for concurrent batch downloads."""

    def __init__(self, count: int, *, stream: TextIO | None = None) -> None:
        """
        Store the total file count and the stream used for output.

        Args:
            count (int): 任务总数。English: total number of jobs.
            stream (TextIO | None, optional): 输出文本流。English: text output stream. 默认：``None``；default: ``None``.
        """
        self.count = count
        self.stream = stream or sys.stdout
        self._lock = threading.Lock()
        self._last_status: dict[int, str] = {}
        self._last_percent: dict[int, int] = {}

    def __call__(self, info: ProgressInfo) -> None:
        """
        Print one update, throttled to status changes or ten-percent buckets.

        Args:
            info (ProgressInfo): 进度信息对象。English: progress information object.
        """
        with self._lock:
            key = info.file_index
            prefix = f"[{key + 1}/{self.count}] {info.filename}"
            status = info.status
            if status in {"completed", "skipped", "cancelled", "error"}:
                if status == "completed":
                    line = f"{prefix}: done, {format_bytes(info.downloaded)} in {format_eta(info.elapsed)}"
                elif status == "skipped":
                    line = f"{prefix}: skipped (already complete)"
                elif status == "cancelled":
                    line = f"{prefix}: cancelled"
                else:
                    line = f"{prefix}: error: {info.error}"
                self._print(line)
                return
            if status != self._last_status.get(key):
                self._last_status[key] = status
                if status == "probing":
                    self._print(f"{prefix}: probing")
                elif status == "merging":
                    self._print(f"{prefix}: merging parts")
                elif status == "verifying":
                    self._print(f"{prefix}: verifying")
                elif status == "retrying":
                    self._print(f"{prefix}: retrying (attempt {info.retries})")
                elif status == "downloading":
                    self._print(f"{prefix}: downloading")
            percent = info.percent
            if percent is not None:
                bucket = int(percent // 10) * 10
                if bucket > self._last_percent.get(key, -1):
                    self._last_percent[key] = bucket
                    self._print(
                        f"{prefix}: {percent:5.1f}%  {format_bytes(info.downloaded)}/"
                        f"{format_bytes(info.total)}"
                    )

    def _print(self, line: str) -> None:
        """
        Write and flush a single progress line.

        Args:
            line (str): 批量进度输出行。English: batch progress output line.
        """
        self.stream.write(line + "\n")
        self.stream.flush()


class _ThreadProgressMonitor:
    """Poll :meth:`Downloader.thread_progress` and print compact worker rows."""

    def __init__(
        self,
        downloader: Downloader,
        *,
        stream: TextIO | None = None,
        interval: float = 0.5,
    ) -> None:
        """
        Configure the poller; ``stream`` defaults to stdout.

        Args:
            downloader (Downloader): 下载器实例。English: downloader instance.
            stream (TextIO | None, optional): 输出文本流。English: text output stream. 默认：``None``；default: ``None``.
            interval (float, optional): 轮询或刷新间隔（秒）。English: polling or refresh interval in seconds. 默认：``0.5``；default: ``0.5``.
        """
        self.downloader = downloader
        self.stream = stream or sys.stdout
        self.interval = interval
        self._last_line = ""

    def run(self, stop: threading.Event) -> None:
        """
        Poll until ``stop`` is set or the download becomes inactive.

        Args:
            stop (threading.Event): 停止事件；置位后监控线程退出。English: stop event; setting it ends the monitor thread.
        """

        while not stop.wait(self.interval):
            snapshot = self.downloader.thread_progress()
            if not snapshot.active:
                continue
            cells: list[str] = []
            for item in snapshot.threads:
                percent = "-" if item.percent is None else f"{item.percent:.0f}%"
                short_name = item.name.rsplit("-", 1)[-1]
                cells.append(f"{short_name}={percent}")
            line = "[threads] " + " ".join(cells)
            if line != self._last_line:
                self._last_line = line
                self.stream.write(line + "\n")
                self.stream.flush()


def build_parser() -> argparse.ArgumentParser:
    """Build the argparse parser for the ``segpull`` command."""
    parser = argparse.ArgumentParser(
        prog="segpull",
        description="Multi-threaded HTTP downloads with resume, checksums and rate limiting.",
    )
    parser.add_argument("urls", nargs="+", help="one or more URLs")
    parser.add_argument("-o", "--output", help="output file (single URL) or directory (multiple URLs)")
    parser.add_argument("-d", "--dir", dest="download_dir", help="base download directory")
    parser.add_argument("-t", "--threads", type=int, help="worker threads per file (default 8)")
    parser.add_argument(
        "--thread-progress",
        action="store_true",
        help="print live per-worker progress for a single download",
    )
    parser.add_argument("--mode", dest="thread_mode", choices=["fixed", "dynamic"], help="threading mode")
    parser.add_argument("--min-threads", type=int, help="minimum threads in dynamic mode")
    parser.add_argument("--max-threads", type=int, help="maximum threads in dynamic mode")
    parser.add_argument("--chunk-size", help="segment size, e.g. 4M or 512KiB")
    parser.add_argument("--max-segments", type=int, help="cap on the number of segments")
    parser.add_argument("--timeout-ms", type=int, help="socket timeout in milliseconds (default 3000)")
    parser.add_argument("--retries", dest="max_retries", type=int, help="absolute retry cap per segment; 0 = unlimited (default 5)")
    parser.add_argument(
        "--retries-per-minute",
        dest="retry_limit_per_minute",
        type=int,
        help="retries allowed per segment in any 60s window; 0 = unlimited (default 30)",
    )
    parser.add_argument(
        "--rate-limit",
        help="shared bytes/second limit, e.g. 2M; split across a batch, full speed for one file",
    )
    parser.add_argument(
        "--low-speed-limit",
        help="bytes/second floor, e.g. 10K; 0 disables low-speed detection",
    )
    parser.add_argument(
        "--low-speed-time",
        type=float,
        help="seconds below the floor before failing (default 10)",
    )
    parser.add_argument("--hash", dest="hash_type", help="checksum algorithm (default sha256)")
    parser.add_argument("--expected-hash", help="expected checksum (optionally sha256:...)")
    parser.add_argument("--part-dir", help="directory for .part-N chunk files")
    parser.add_argument("--config", help="TOML/JSON configuration file")
    parser.add_argument("--concurrency", type=int, help="files downloaded at once (default 3)")
    parser.add_argument("--overwrite", action="store_true", default=None, help="replace an existing output file")
    parser.add_argument("--no-verify", dest="verify", action="store_false", default=None, help="skip checksum computation")
    parser.add_argument("--no-resume", dest="resume", action="store_false", default=None, help="ignore saved resume state")
    parser.add_argument("--keep-parts", dest="delete_parts", action="store_false", default=None, help="keep .part-N files after success")
    parser.add_argument("--no-console-log", dest="log_console", action="store_false", default=None, help="disable console logging")
    parser.add_argument("--log-file", help="write logs to this file")
    parser.add_argument("--log-level", help="DEBUG, INFO, WARNING, ERROR (default INFO)")
    parser.add_argument("--json", action="store_true", help="print machine-readable results")
    parser.add_argument("-q", "--quiet", action="store_true", help="disable progress output")
    parser.add_argument("--version", action="version", version=f"segpull {__version__}")
    return parser


def _overrides(args: argparse.Namespace) -> dict[str, Any]:
    """
    Collect non-``None`` CLI option values as config overrides.

    Args:
        args (argparse.Namespace): 已解析的命令行参数。English: parsed command-line arguments.
    """
    values = {
        "download_dir": args.download_dir,
        "threads": args.threads,
        "thread_mode": args.thread_mode,
        "min_threads": args.min_threads,
        "max_threads": args.max_threads,
        "chunk_size": args.chunk_size,
        "max_segments": args.max_segments,
        "timeout_ms": args.timeout_ms,
        "max_retries": args.max_retries,
        "retry_limit_per_minute": args.retry_limit_per_minute,
        "rate_limit": args.rate_limit,
        "low_speed_limit": args.low_speed_limit,
        "low_speed_time": args.low_speed_time,
        "hash_type": args.hash_type,
        "expected_hash": args.expected_hash,
        "part_dir": args.part_dir,
        "overwrite": args.overwrite,
        "verify": args.verify,
        "resume": args.resume,
        "delete_parts": args.delete_parts,
        "log_console": args.log_console,
        "log_file": args.log_file,
        "log_level": args.log_level,
    }
    return {key: value for key, value in values.items() if value is not None}


def _result_payload(result: DownloadResult) -> dict[str, Any]:
    """
    Convert a :class:`DownloadResult` into a JSON-ready dict.

    Args:
        result (DownloadResult): 下载结果对象。English: download result object.
    """
    return {
        "url": result.url,
        "path": str(result.path) if result.path is not None else None,
        "size": result.size,
        "elapsed": round(result.elapsed, 3),
        "success": result.success,
        "skipped": result.skipped,
        "retries": result.retries,
        "threads": result.threads,
        "final_url": result.final_url,
        "redirects": list(result.redirects),
        "checksum": result.checksum,
        "hash_type": result.hash_type,
        "error": str(result.error) if result.error is not None else None,
    }


def main(argv: Sequence[str] | None = None) -> int:
    """
    Run the CLI and return a process exit code.

    Args:
        argv (Sequence[str] | None, optional): 命令行参数列表；为空时读取 sys.argv。English: command-line arguments; reads sys.argv when empty. 默认：``None``；default: ``None``.
    """
    parser = build_parser()
    args = parser.parse_args(argv)
    cancel = threading.Event()
    try:
        config = DownloadConfig.load(args.config, cancel_event=cancel, **_overrides(args))
        if args.download_dir is not None and args.output is None:
            # An explicit -d must win over a persisted dest in the config file.
            config = config.copy(dest=None)
    except SegpullError as exc:
        parser.error(str(exc))
        return 2

    show_progress = not args.quiet and not args.json

    try:
        if len(args.urls) == 1:
            progress = None
            if show_progress:
                progress = ConsoleProgress()
            downloader = Downloader(config)
            monitor_stop = threading.Event()
            monitor_thread = None
            if show_progress and args.thread_progress:
                monitor = _ThreadProgressMonitor(downloader)
                monitor_thread = WorkerThread(
                    target=lambda: monitor.run(monitor_stop),
                    name="segpull-thread-progress",
                    daemon=True,
                )
                monitor_thread.start()
            try:
                result = downloader.download(args.urls[0], dest=args.output, progress=progress)
            finally:
                monitor_stop.set()
                if monitor_thread is not None:
                    monitor_thread.join(timeout=1.0)
            results = [result]
        else:
            progress = _BatchProgress(len(args.urls)) if show_progress else None
            manager = DownloadManager(config, concurrency=args.concurrency or 3)
            results = manager.download_all(args.urls, dest=args.output, progress=progress)
    except KeyboardInterrupt:
        cancel.set()
        print("\nsegpull: cancelled", file=sys.stderr)
        return 130
    except SegpullError as exc:
        print(f"segpull: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps([_result_payload(result) for result in results], indent=2))
    elif not args.quiet:
        for result in results:
            if result.success:
                suffix = " (skipped)" if result.skipped else ""
                print(f"Saved {result.path} ({format_bytes(result.size)}){suffix}")
            else:
                print(f"Failed {result.url}: {result.error}", file=sys.stderr)

    return 0 if all(result.success for result in results) else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
