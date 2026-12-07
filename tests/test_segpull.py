"""End-to-end tests against a local, range-capable HTTP server.

Run with::

    python -m unittest discover -s tests -v

pytest is not required.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from segpull import (
    ChecksumMismatchError,
    DiskSpaceInsufficientError,
    DownloadCancelled,
    DownloadConfig,
    Downloader,
    DownloadManager,
    HAS_NATIVE,
    NetworkTimeoutError,
    PartsDirOccupiedError,
    SegpullError,
    backend_info,
    backend_name,
    download,
)
from segpull._backend import Thread as BackendThread
from segpull._backend import run_parallel
from segpull.cli import main as cli_main
from segpull.errors import ConfigError
from segpull.http2 import HAS_HTTPX, download_http2
from segpull.logging_utils import reset_logging
from segpull.progress import ProgressInfo
from segpull.state import load_state, part_path, state_path

DATA = bytes((index * 37 + 11) % 256 for index in range(300_000))
SLOW_DATA = bytes((index * 17 + 3) % 256 for index in range(512_000))
EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()


def bulk_payload(name: str) -> bytes:
    """Return deterministic, per-name payload for concurrent batch tests."""
    size = 80_000 + (sum(name.encode("utf-8")) % 5) * 20_000
    seed = sum(name.encode("utf-8")) % 251
    return bytes((index * 13 + seed) % 256 for index in range(size))


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    flaky_failures = 2
    flaky_lock = threading.Lock()
    flaky_seen = 0
    stall_lock = threading.Lock()
    stall_seen = 0

    def log_message(self, fmt: str, *args) -> None:  # noqa: A003 - stdlib hook
        return None

    # ------------------------------------------------------------------ helpers
    def _payload(self) -> tuple[bytes, bool, bool]:
        path = self.path.split("?", 1)[0]
        if path.startswith("/bulk/"):
            return bulk_payload(path.rsplit("/", 1)[-1]), True, False
        if path == "/empty.bin":
            return b"", True, False
        if path == "/slow.bin":
            return SLOW_DATA, True, True
        if path == "/norange.bin":
            return DATA, False, False
        if path == "/flaky.bin":
            return DATA, True, False
        if path == "/stall.bin":
            return DATA, False, False
        return DATA, True, False

    def _headers(
        self,
        total: int,
        supports_ranges: bool,
        content_length: int | None = None,
    ) -> None:
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("ETag", '"fixture-v1"')
        self.send_header("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
        self.send_header("Content-Length", str(total if content_length is None else content_length))
        self.send_header("Accept-Ranges", "bytes" if supports_ranges else "none")

    def _parse_range(self, total: int) -> tuple[int, int] | None:
        raw = self.headers.get("Range")
        if not raw:
            return None
        match = re.fullmatch(r"bytes=(\d+)-(\d*)", raw.strip())
        if not match:
            return None
        start = int(match.group(1))
        end = int(match.group(2)) if match.group(2) else total - 1
        end = min(end, total - 1)
        if start >= total:
            return (start, -1)
        return start, end

    def _send_error_body(self, code: int) -> None:
        body = f"error {code}".encode()
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # -------------------------------------------------------------------- verbs
    def do_HEAD(self) -> None:  # noqa: N802 - stdlib hook
        payload, supports_ranges, _slow = self._payload()
        path = self.path.split("?", 1)[0]
        if path == "/missing":
            self._send_error_body(404)
            return
        self.send_response(200)
        self._headers(len(payload), supports_ranges)
        self.end_headers()

    def do_GET(self) -> None:  # noqa: N802 - stdlib hook
        path = self.path.split("?", 1)[0]
        if path == "/missing":
            self._send_error_body(404)
            return
        if path == "/redirect":
            self.send_response(302)
            self.send_header("Location", "/data.bin")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if path == "/flaky.bin":
            with self.flaky_lock:
                type(self).flaky_seen += 1
                seen = type(self).flaky_seen
            if seen <= self.flaky_failures:
                self._send_error_body(500)
                return

        if path == "/expired.bin":
            query = self.path.split("?", 1)[1] if "?" in self.path else ""
            if "token=fresh" not in query:
                self._send_error_body(403)
                return

        if path == "/stall.bin" and not self.headers.get("Range"):
            with self.stall_lock:
                type(self).stall_seen += 1
                first = type(self).stall_seen == 1
            if first:
                payload = DATA
                self.send_response(200)
                self._headers(len(payload), False)
                self.end_headers()
                try:
                    self.wfile.write(payload[:16 * 1024])
                    self.wfile.flush()
                    time.sleep(1.0)
                    self.wfile.write(payload[16 * 1024 :])
                except OSError:
                    pass
                return

        payload, supports_ranges, slow = self._payload()
        total = len(payload)
        requested_range = self._parse_range(total) if supports_ranges else None
        if requested_range is not None and requested_range[1] < 0:
            self.send_response(416)
            self.send_header("Content-Range", f"bytes */{total}")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if requested_range is not None:
            start, end = requested_range
            body = payload[start : end + 1]
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
        else:
            body = payload
            self.send_response(200)
        self._headers(total, supports_ranges, len(body) if requested_range is not None else None)
        self.end_headers()

        try:
            if slow:
                for offset in range(0, len(body), 8192):
                    self.wfile.write(body[offset : offset + 8192])
                    self.wfile.flush()
                    time.sleep(0.008)
                return
            self.wfile.write(body)
        except OSError:
            # The client cancelled or timed out; this is expected in tests.
            pass


class ServerCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        _Handler.flaky_seen = 0
        _Handler.stall_seen = 0
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        host, port = cls.server.server_address[:2]
        cls.base = f"http://{host}:{port}"

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=5)

    def setUp(self) -> None:
        _Handler.flaky_seen = 0
        _Handler.stall_seen = 0
        self._tmp = tempfile.TemporaryDirectory(prefix="segpull-test-")
        self.tmp = Path(self._tmp.name)

    def tearDown(self) -> None:
        reset_logging()
        self._tmp.cleanup()

    def config(self, **overrides) -> DownloadConfig:
        defaults = dict(
            threads=4,
            chunk_size=32 * 1024,
            read_size=16 * 1024,
            timeout_ms=4000,
            retry_backoff=0.01,
            retry_backoff_max=0.05,
            progress_callback=None,
            log_console=False,
            log_level="ERROR",
        )
        defaults.update(overrides)
        return DownloadConfig(**defaults)


class TestConfig(unittest.TestCase):
    def test_size_and_bool_parsing(self) -> None:
        from segpull import parse_size

        self.assertEqual(parse_size("4M"), 4 * 1024 * 1024)
        self.assertEqual(parse_size("1.5 GiB"), int(1.5 * 1024**3))
        self.assertEqual(parse_size("512KB"), 512 * 1024)
        with self.assertRaises(ConfigError):
            parse_size("nonsense")

    def test_invalid_config(self) -> None:
        with self.assertRaises(ConfigError):
            DownloadConfig(threads=0)
        with self.assertRaises(ConfigError):
            DownloadConfig(thread_mode="custom")
        with self.assertRaises(ConfigError):
            DownloadConfig(hash_type="not-a-hash")

    def test_extended_environment_overrides(self) -> None:
        with mock.patch.dict(
            os.environ,
            {
                "SEGPULL_READ_SIZE": "32K",
                "SEGPULL_KEEP_PARTS_ON_ERROR": "false",
                "SEGPULL_OVERWRITE": "true",
                "SEGPULL_PROXY": "http://127.0.0.1:9",
                "SEGPULL_VERIFY_TLS": "false",
                "SEGPULL_PROGRESS_INTERVAL": "0.25",
            },
            clear=False,
        ):
            config = DownloadConfig.load()
        self.assertEqual(config.read_size, 32 * 1024)
        self.assertFalse(config.keep_parts_on_error)
        self.assertTrue(config.overwrite)
        self.assertEqual(config.proxy, "http://127.0.0.1:9")
        self.assertFalse(config.verify_tls)
        self.assertEqual(config.progress_interval, 0.25)

    def test_file_and_env_precedence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "segpull.json"
            path.write_text(
                json.dumps({"segpull": {"threads": 3, "chunk_size": "64K"}}),
                encoding="utf-8",
            )
            loaded = DownloadConfig.load(path, env=False)
            self.assertEqual(loaded.threads, 3)
            self.assertEqual(loaded.chunk_size, 64 * 1024)

            toml_path = Path(tmp) / "segpull.toml"
            toml_path.write_text(
                '[segpull]\nthreads = 2\nchunk_size = "32K"\n',
                encoding="utf-8",
            )
            toml_config = DownloadConfig.load(toml_path, env=False)
            self.assertEqual(toml_config.threads, 2)
            self.assertEqual(toml_config.chunk_size, 32 * 1024)

            with mock.patch.dict(
                os.environ,
                {"SEGPULL_THREADS": "5", "SEGPULL_CHUNK_SIZE": "1M"},
                clear=False,
            ):
                loaded = DownloadConfig.load(path, env=True)
                self.assertEqual(loaded.threads, 5)
                self.assertEqual(loaded.chunk_size, 1024 * 1024)
                explicit = DownloadConfig.load(path, threads=2)
                self.assertEqual(explicit.threads, 2)

    def test_explicit_none_resets_persisted_value(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "segpull.toml"
            path.write_text(
                '[segpull]\nrate_limit = "1M"\nthreads = 6\n',
                encoding="utf-8",
            )
            loaded = DownloadConfig.load(path, env=False)
            self.assertEqual(loaded.rate_limit, 1024 * 1024)
            reset = DownloadConfig.load(path, env=False, rate_limit=None)
            self.assertIsNone(reset.rate_limit)
            self.assertEqual(reset.threads, 6)


class TestDownload(ServerCase):
    def test_single_stream_and_checksum(self) -> None:
        dest = self.tmp / "data.bin"
        result = download(f"{self.base}/data.bin", dest, config=self.config(threads=1))
        self.assertTrue(result.success)
        self.assertEqual(dest.read_bytes(), DATA)
        self.assertEqual(result.size, len(DATA))
        self.assertEqual(result.checksum, hashlib.sha256(DATA).hexdigest())
        self.assertFalse(state_path(dest.parent / f".{dest.name}.parts", dest.name).exists())
        self.assertFalse((dest.parent / f".{dest.name}.parts").exists())

    def test_multithreaded_download(self) -> None:
        dest = self.tmp / "multi.bin"
        seen: list[str] = []

        def progress(info: ProgressInfo) -> None:
            seen.append(info.status)

        result = Downloader(
            self.config(threads=4, progress_callback=progress)
        ).download(f"{self.base}/data.bin", dest=dest)
        self.assertEqual(dest.read_bytes(), DATA)
        self.assertEqual(result.checksum, hashlib.sha256(DATA).hexdigest())
        self.assertGreaterEqual(result.threads, 2)
        self.assertIn("completed", seen)

    def test_range_fallback_when_server_ignores_ranges(self) -> None:
        dest = self.tmp / "norange.bin"
        result = download(
            f"{self.base}/norange.bin",
            dest,
            config=self.config(threads=4, chunk_size=16 * 1024),
        )
        self.assertEqual(dest.read_bytes(), DATA)
        self.assertEqual(result.threads, 1)

    def test_redirect(self) -> None:
        dest = self.tmp / "redirect.bin"
        result = download(f"{self.base}/redirect", dest, config=self.config(threads=2))
        self.assertEqual(dest.read_bytes(), DATA)
        self.assertTrue(result.success)
        self.assertTrue(result.final_url.endswith("/data.bin"))
        self.assertTrue(any(url.endswith("/data.bin") for url in result.redirects))

    def test_checksum_mismatch_leaves_no_final_file(self) -> None:
        dest = self.tmp / "bad.bin"
        with self.assertRaises(ChecksumMismatchError):
            download(
                f"{self.base}/data.bin",
                dest,
                config=self.config(threads=2),
                expected_hash="0" * 64,
            )
        self.assertFalse(dest.exists())
        part_dir = dest.parent / f".{dest.name}.parts"
        self.assertFalse(any(part_dir.glob(f"{dest.name}.part-*")))
        self.assertFalse(state_path(part_dir, dest.name).exists())

    def test_checksum_error_can_be_handled_by_callback(self) -> None:
        seen: list[SegpullError] = []

        def handler(error: SegpullError) -> bool:
            seen.append(error)
            return True

        dest = self.tmp / "handled.bin"
        result = download(
            f"{self.base}/data.bin",
            dest,
            config=self.config(threads=2),
            expected_hash="0" * 64,
            on_error=handler,
        )
        self.assertFalse(result.success)
        self.assertEqual(len(seen), 1)
        self.assertIsInstance(seen[0], ChecksumMismatchError)
        self.assertEqual(result.error, seen[0])
        self.assertFalse(dest.exists())

    def test_occupied_parts_path_has_specific_error(self) -> None:
        occupied = self.tmp / "occupied-parts"
        occupied.write_text("not a directory", encoding="utf-8")
        with self.assertRaises(PartsDirOccupiedError) as caught:
            download(
                f"{self.base}/data.bin",
                self.tmp / "occupied.bin",
                config=self.config(part_dir=occupied),
            )
        self.assertEqual(str(caught.exception.code), "SEGPULL_PARTS_DIR_OCCUPIED")

    def test_disk_space_is_checked_before_download(self) -> None:
        with mock.patch(
            "segpull.downloader.shutil.disk_usage",
            return_value=SimpleNamespace(free=1, used=0, total=1),
        ):
            with self.assertRaises(DiskSpaceInsufficientError):
                download(
                    f"{self.base}/data.bin",
                    self.tmp / "no-space.bin",
                    config=self.config(threads=2),
                )

    def test_empty_file(self) -> None:
        dest = self.tmp / "empty.bin"
        dest.write_bytes(b"stale content that must be truncated")
        result = download(
            f"{self.base}/empty.bin",
            dest,
            config=self.config(threads=2),
            expected_hash=EMPTY_SHA256,
        )
        self.assertEqual(dest.read_bytes(), b"")
        self.assertEqual(result.size, 0)

    def test_existing_file_is_skipped(self) -> None:
        dest = self.tmp / "skip.bin"
        dest.write_bytes(DATA)
        result = download(f"{self.base}/data.bin", dest, config=self.config(threads=2))
        self.assertTrue(result.skipped)
        self.assertEqual(dest.read_bytes(), DATA)

    def test_retry_on_server_errors(self) -> None:
        dest = self.tmp / "flaky.bin"
        result = download(
            f"{self.base}/flaky.bin",
            dest,
            config=self.config(threads=1, chunk_size=len(DATA), max_retries=4),
        )
        self.assertEqual(dest.read_bytes(), DATA)
        self.assertGreaterEqual(result.retries, 2)

    def test_stall_timeout_retries(self) -> None:
        dest = self.tmp / "stall.bin"
        result = download(
            f"{self.base}/stall.bin",
            dest,
            config=self.config(
                threads=1,
                timeout_ms=300,
                max_retries=3,
                read_size=8192,
                chunk_size=len(DATA),
                retry_backoff=0.02,
            ),
        )
        self.assertEqual(dest.read_bytes(), DATA)
        self.assertGreaterEqual(result.retries, 1)
        self.assertLess(result.elapsed, 6.0)

    def test_expired_link_uses_url_refresher(self) -> None:
        dest = self.tmp / "expired.bin"
        calls: list[str] = []

        def refresh(url: str) -> str:
            calls.append(url)
            return f"{self.base}/expired.bin?token=fresh"

        result = download(
            f"{self.base}/expired.bin?token=old",
            dest,
            config=self.config(
                threads=1,
                max_retries=2,
                retry_backoff=0.01,
                url_refresher=refresh,
            ),
        )
        self.assertEqual(dest.read_bytes(), DATA)
        self.assertTrue(calls)
        self.assertGreaterEqual(result.retries, 1)

    def test_rate_limit_slows_download(self) -> None:
        dest = self.tmp / "limited.bin"
        result = download(
            f"{self.base}/data.bin",
            dest,
            config=self.config(threads=1, rate_limit=200 * 1024, read_size=16 * 1024),
        )
        self.assertEqual(dest.read_bytes(), DATA)
        self.assertGreater(result.elapsed, 0.3)

    def test_low_speed_detection_raises_network_timeout(self) -> None:
        dest = self.tmp / "low-speed.bin"
        with self.assertRaises(NetworkTimeoutError):
            download(
                f"{self.base}/slow.bin",
                dest,
                config=self.config(
                    threads=1,
                    chunk_size=512_000,
                    max_retries=1,
                    low_speed_limit=10 * 1024 * 1024,
                    low_speed_time=0.2,
                ),
            )
        self.assertFalse(dest.exists())

    def test_manual_reassign_redistributes_remaining_work(self) -> None:
        dest = self.tmp / "reassign.bin"
        downloader = Downloader(
            self.config(
                threads=2,
                thread_mode="dynamic",
                min_threads=2,
                max_threads=4,
                rate_limit=256 * 1024,
                chunk_size=32 * 1024,
            )
        )
        results = []
        worker = threading.Thread(
            target=lambda: results.append(
                downloader.download(f"{self.base}/slow.bin", dest)
            )
        )
        worker.start()
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if downloader.thread_progress().status == "downloading":
                break
            time.sleep(0.02)
        self.assertTrue(downloader.reassign())
        worker.join(timeout=10.0)
        self.assertFalse(worker.is_alive())
        self.assertEqual(len(results), 1)
        self.assertTrue(results[0].success)
        self.assertGreaterEqual(downloader.thread_progress().reassignments, 1)
        self.assertEqual(dest.read_bytes(), SLOW_DATA)

    def test_dynamic_threads(self) -> None:
        dest = self.tmp / "dynamic.bin"
        result = download(
            f"{self.base}/data.bin",
            dest,
            config=self.config(
                thread_mode="dynamic",
                threads=1,
                min_threads=1,
                max_threads=4,
                chunk_size=32 * 1024,
                scale_interval=0.05,
            ),
        )
        self.assertEqual(dest.read_bytes(), DATA)
        self.assertGreaterEqual(result.threads, 1)

    def test_thread_progress(self) -> None:
        downloader = Downloader(self.config(threads=3, chunk_size=64 * 1024))
        self.assertEqual(downloader.thread_progress().status, "idle")
        box: dict[str, object] = {}

        def run() -> None:
            box["result"] = downloader.download(f"{self.base}/slow.bin", self.tmp / "slow.bin")

        worker = threading.Thread(target=run)
        worker.start()
        snapshot = None
        deadline = time.time() + 10
        while worker.is_alive() and time.time() < deadline:
            current = downloader.thread_progress()
            if current.threads and any(item.downloaded > 0 for item in current.threads):
                snapshot = current
                break
            time.sleep(0.01)
        worker.join(10)
        self.assertFalse(worker.is_alive())
        self.assertIn("result", box)
        self.assertTrue(box["result"].success)
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertGreaterEqual(len(snapshot.threads), 1)
        self.assertTrue(any(item.total for item in snapshot.threads))
        self.assertTrue(any(item.downloaded > 0 for item in snapshot.threads))
        self.assertIn("threads", snapshot.as_dict())
        json.dumps(snapshot.as_dict())
        self.assertGreaterEqual(snapshot.active_threads, 1)
        self.assertIsNotNone(snapshot.percent)

        final = downloader.thread_progress()
        self.assertEqual(final.status, "completed")
        self.assertTrue(final.threads)
        self.assertTrue(all(item.status == "finished" for item in final.threads))

    def test_log_file(self) -> None:
        dest = self.tmp / "logged.bin"
        log_file = self.tmp / "segpull.log"
        result = download(
            f"{self.base}/data.bin",
            dest,
            config=self.config(
                threads=2, log_file=log_file, log_console=False, log_level="INFO"
            ),
        )
        self.assertTrue(result.success)
        text = log_file.read_text(encoding="utf-8")
        self.assertIn("Downloading", text)
        self.assertIn("Completed", text)

    def test_keep_parts_when_requested(self) -> None:
        dest = self.tmp / "keep.bin"
        result = download(
            f"{self.base}/data.bin",
            dest,
            config=self.config(threads=2, delete_parts=False),
        )
        part_dir = dest.parent / f".{dest.name}.parts"
        self.assertTrue(result.success)
        first_part = part_path(part_dir, dest.name, 0)
        self.assertEqual(first_part.name, f"{dest.name}.part-1")
        self.assertTrue(first_part.exists())
        self.assertFalse(state_path(part_dir, dest.name).exists())

    def test_custom_part_dir(self) -> None:
        dest = self.tmp / "out" / "custom.bin"
        part_dir = self.tmp / "parts"
        result = download(
            f"{self.base}/data.bin",
            dest,
            config=self.config(threads=2, part_dir=part_dir),
        )
        self.assertTrue(result.success)
        self.assertFalse(any(part_dir.glob("*.part-*")))

    def test_custom_thread_rule(self) -> None:
        dest = self.tmp / "custom-rule.bin"
        result = download(
            f"{self.base}/data.bin",
            dest,
            config=self.config(
                threads=4,
                thread_mode="custom",
                thread_rule=lambda context: 2,
            ),
        )
        self.assertEqual(dest.read_bytes(), DATA)
        self.assertGreaterEqual(result.threads, 1)

    def test_resume_after_cancel(self) -> None:
        dest = self.tmp / "resume.bin"
        cancel = threading.Event()
        progress_state: dict[str, int] = {"max": 0}
        lock = threading.Lock()

        def cancel_late(info: ProgressInfo) -> None:
            if info.downloaded:
                with lock:
                    progress_state["max"] = max(progress_state["max"], info.downloaded)
                if info.downloaded >= 120 * 1024:
                    cancel.set()

        first = self.config(
            threads=2,
            chunk_size=64 * 1024,
            cancel_event=cancel,
            progress_callback=cancel_late,
            skip_existing=False,
        )
        with self.assertRaises(DownloadCancelled):
            Downloader(first).download(f"{self.base}/slow.bin", dest=dest)
        self.assertFalse(dest.exists())

        part_dir = dest.parent / f".{dest.name}.parts"
        parts = list(part_dir.glob(f"{dest.name}.part-*"))
        self.assertTrue(parts, "partial chunks should be preserved on cancellation")
        for part in parts:
            self.assertRegex(part.name, rf"^{re.escape(dest.name)}\.part-\d+$")
        state_file = state_path(part_dir, dest.name)
        self.assertTrue(state_file.exists())
        self.assertIsNotNone(load_state(state_file))

        second = self.config(threads=2, chunk_size=64 * 1024)
        result = Downloader(second).download(f"{self.base}/slow.bin", dest=dest)
        self.assertEqual(dest.read_bytes(), SLOW_DATA)
        self.assertEqual(result.checksum, hashlib.sha256(SLOW_DATA).hexdigest())
        self.assertFalse(part_dir.exists())

    def test_many_files_concurrently(self) -> None:
        count = 7
        names = [f"stress-{index}.bin" for index in range(count)]
        urls = [f"{self.base}/bulk/{name}" for name in names]
        out = self.tmp / "stress-batch"
        seen: list[tuple[int, int]] = []

        def on_progress(info: ProgressInfo) -> None:
            seen.append((info.file_index, info.file_count))

        manager = DownloadManager(self.config(threads=3), concurrency=4)
        results = manager.download_all(urls, dest=out, progress=on_progress)

        self.assertEqual(len(results), count)
        self.assertTrue(all(result.success for result in results))
        for name in names:
            self.assertEqual((out / name).read_bytes(), bulk_payload(name))
        self.assertTrue(seen)
        self.assertEqual({index for index, _ in seen}, set(range(count)))
        self.assertTrue(all(total == count for _, total in seen))


class TestBatch(ServerCase):
    def test_batch_order_and_failure_isolation(self) -> None:
        out = self.tmp / "batch"
        manager = DownloadManager(self.config(threads=2), concurrency=3)
        urls = [
            f"{self.base}/data.bin",
            f"{self.base}/missing",
            f"{self.base}/slow.bin",
        ]
        results = manager.download_all(urls, dest=out)
        self.assertEqual([result.url for result in results], urls)
        self.assertTrue(results[0].success)
        self.assertFalse(results[1].success)
        self.assertTrue(results[2].success)
        self.assertEqual((out / "data.bin").read_bytes(), DATA)
        self.assertEqual((out / "slow.bin").read_bytes(), SLOW_DATA)

    def test_batch_raise_on_error(self) -> None:
        manager = DownloadManager(self.config(threads=1), concurrency=2)
        with self.assertRaises(Exception):
            manager.download_all(
                [f"{self.base}/data.bin", f"{self.base}/missing"],
                dest=self.tmp / "batch2",
                raise_on_error=True,
            )

    def test_batch_uses_configured_dest_as_directory(self) -> None:
        out = self.tmp / "configured"
        manager = DownloadManager(self.config(threads=1, dest=out), concurrency=2)
        results = manager.download_all(
            [f"{self.base}/data.bin", f"{self.base}/slow.bin"]
        )
        self.assertTrue(all(result.success for result in results))
        self.assertEqual((out / "data.bin").read_bytes(), DATA)
        self.assertEqual((out / "slow.bin").read_bytes(), SLOW_DATA)

    def test_batch_rejects_file_dest_for_multiple_urls(self) -> None:
        target = self.tmp / "not-a-directory.bin"
        target.write_bytes(b"x")
        manager = DownloadManager(self.config(threads=1), concurrency=2)
        with self.assertRaises(ConfigError):
            manager.download_all(
                [f"{self.base}/data.bin", f"{self.base}/slow.bin"],
                dest=target,
            )

    def test_duplicate_urls_rejected(self) -> None:
        manager = DownloadManager(self.config(threads=1), concurrency=2)
        with self.assertRaises(ConfigError):
            manager.download_all(
                [f"{self.base}/data.bin", f"{self.base}/data.bin"],
                dest=self.tmp / "batch3",
            )


@unittest.skipUnless(HAS_HTTPX, "httpx is not installed")
class TestHttp2Addon(ServerCase):
    def test_segmented_download(self) -> None:
        dest = self.tmp / "http2.bin"
        config = DownloadConfig(
            threads=4,
            chunk_size=65_536,
            verify=False,
            timeout_ms=5_000,
        )
        result = download_http2(
            f"{self.base}/data.bin",
            dest,
            config=config,
        )
        self.assertEqual(dest.read_bytes(), DATA)
        self.assertEqual(result.size, len(DATA))
        self.assertFalse(list((self.tmp / f".{dest.name}.parts").glob("*.part-*")))

    def test_falls_back_when_ranges_are_not_supported(self) -> None:
        dest = self.tmp / "http2-norange.bin"
        config = DownloadConfig(threads=3, verify=False, timeout_ms=5_000)
        download_http2(f"{self.base}/norange.bin", dest, config=config)
        self.assertEqual(dest.read_bytes(), DATA)


class TestBackend(unittest.TestCase):
    def test_backend_contract(self) -> None:
        self.assertIn(backend_name, {"cpp", "python"})
        info = backend_info()
        self.assertEqual(info["backend"], backend_name)
        self.assertEqual(info["native"], HAS_NATIVE)
        if HAS_NATIVE:
            self.assertIsNone(info["error"])
        else:
            self.assertIsInstance(info["error"], str)

    def test_run_parallel_preserves_order(self) -> None:
        results = run_parallel([lambda value=value: value * value for value in range(8)], 3)
        self.assertEqual(results, [value * value for value in range(8)])

    def test_run_parallel_raises_worker_error(self) -> None:
        def boom() -> None:
            raise ValueError("native boom")

        with self.assertRaisesRegex(ValueError, "native boom"):
            run_parallel([boom, lambda: 1], 2)

    def test_thread_wrapper(self) -> None:
        gate = threading.Event()
        seen: list[str] = []
        worker = BackendThread(
            target=lambda: (gate.wait(2), seen.append("ran")),
            name="backend-probe",
            daemon=True,
        )
        self.assertFalse(worker.is_alive())
        worker.start()
        self.assertEqual(worker.name, "backend-probe")
        self.assertIsNotNone(worker.ident)
        gate.set()
        worker.join(2.0)
        self.assertTrue(seen)
        self.assertFalse(worker.is_alive())


class TestCli(ServerCase):
    def test_cli_single_file(self) -> None:
        out = self.tmp / "cli.bin"
        buffer = StringIO()
        with redirect_stdout(buffer):
            code = cli_main(
                [
                    f"{self.base}/data.bin",
                    "-o",
                    str(out),
                    "-t",
                    "2",
                    "--chunk-size",
                    "32K",
                    "--no-console-log",
                ]
            )
        self.assertEqual(code, 0)
        self.assertEqual(out.read_bytes(), DATA)

    def test_cli_json_batch(self) -> None:
        out = self.tmp / "cli-batch"
        buffer = StringIO()
        with redirect_stdout(buffer):
            code = cli_main(
                [
                    f"{self.base}/data.bin",
                    f"{self.base}/empty.bin",
                    "-o",
                    str(out),
                    "--json",
                    "--concurrency",
                    "2",
                    "--no-console-log",
                ]
            )
        self.assertEqual(code, 0)
        payload = json.loads(buffer.getvalue())
        self.assertEqual(len(payload), 2)
        self.assertTrue(all(item["success"] for item in payload))

    def test_cli_thread_progress(self) -> None:
        out = self.tmp / "cli-thread.bin"
        buffer = StringIO()
        with redirect_stdout(buffer):
            code = cli_main(
                [
                    f"{self.base}/slow.bin",
                    "-o",
                    str(out),
                    "-t",
                    "3",
                    "--chunk-size",
                    "32K",
                    "--thread-progress",
                    "--rate-limit",
                    "150K",
                    "--no-console-log",
                ]
            )
        self.assertEqual(code, 0)
        self.assertEqual(out.read_bytes(), SLOW_DATA)
        self.assertIn("[threads]", buffer.getvalue())

    def test_cli_download_dir_overrides_config_dest(self) -> None:
        out = self.tmp / "cli-dir"
        wrong = self.tmp / "wrong-dest"
        config_file = self.tmp / "cli.toml"
        config_file.write_text(
            f"[segpull]\ndest = '{wrong.as_posix()}'\n", encoding="utf-8"
        )
        buffer = StringIO()
        with redirect_stdout(buffer):
            code = cli_main(
                [
                    f"{self.base}/data.bin",
                    "-d",
                    str(out),
                    "--config",
                    str(config_file),
                    "--no-console-log",
                ]
            )
        self.assertEqual(code, 0)
        self.assertEqual((out / "data.bin").read_bytes(), DATA)
        self.assertFalse(wrong.exists())

    def test_cli_batch_concurrency_stress(self) -> None:
        count = 7
        names = [f"cli-stress-{index}.bin" for index in range(count)]
        urls = [f"{self.base}/bulk/{name}" for name in names]
        out = self.tmp / "cli-stress"
        buffer = StringIO()
        with redirect_stdout(buffer):
            code = cli_main(
                [
                    *urls,
                    "-d",
                    str(out),
                    "--json",
                    "--concurrency",
                    "4",
                    "--threads",
                    "3",
                    "--chunk-size",
                    "16K",
                    "--timeout-ms",
                    "5000",
                    "--no-console-log",
                ]
            )
        self.assertEqual(code, 0)
        payload = json.loads(buffer.getvalue())
        self.assertEqual(len(payload), count)
        self.assertTrue(all(item["success"] for item in payload))
        self.assertEqual([item["url"] for item in payload], urls)
        for name in names:
            self.assertEqual((out / name).read_bytes(), bulk_payload(name))

    def test_cli_high_thread_count(self) -> None:
        out = self.tmp / "cli-wide.bin"
        buffer = StringIO()
        with redirect_stdout(buffer):
            code = cli_main(
                [
                    f"{self.base}/slow.bin",
                    "-o",
                    str(out),
                    "--threads",
                    "8",
                    "--chunk-size",
                    "16K",
                    "--rate-limit",
                    "2M",
                    "--no-console-log",
                ]
            )
        self.assertEqual(code, 0)
        self.assertEqual(out.read_bytes(), SLOW_DATA)


@unittest.skipUnless(HAS_NATIVE, "native C++ backend is not built")
class TestNativeStress(unittest.TestCase):
    def test_run_parallel_many_tasks(self) -> None:
        count = 200
        workers = 16
        lock = threading.Lock()
        state = {"active": 0, "peak": 0}

        def task(index: int) -> int:
            with lock:
                state["active"] += 1
                state["peak"] = max(state["peak"], state["active"])
            time.sleep(0.002)
            with lock:
                state["active"] -= 1
            return index * 3

        results = run_parallel(
            [lambda index=index: task(index) for index in range(count)], workers
        )
        self.assertEqual(results, [index * 3 for index in range(count)])
        self.assertGreaterEqual(state["peak"], 2)
        self.assertLessEqual(state["peak"], workers)

    def test_many_native_threads(self) -> None:
        count = 64
        gate = threading.Event()
        lock = threading.Lock()
        started: list[int] = []

        def worker(index: int) -> None:
            with lock:
                started.append(index)
            gate.wait(5.0)

        threads = [
            BackendThread(
                target=lambda index=index: worker(index),
                name=f"stress-{index}",
                daemon=True,
            )
            for index in range(count)
        ]
        for thread in threads:
            thread.start()
        self.assertTrue(all(thread.is_alive() for thread in threads))
        gate.set()
        for thread in threads:
            thread.join(5.0)
            self.assertFalse(thread.is_alive())
        self.assertEqual(sorted(started), list(range(count)))


if __name__ == "__main__":
    unittest.main()
