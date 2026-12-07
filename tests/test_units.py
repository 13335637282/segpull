"""Unit tests for helpers that do not need a live HTTP server."""

from __future__ import annotations

import hashlib
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from segpull import (
    ChecksumMismatchError,
    DiskSpaceInsufficientError,
    DownloadConfig,
    ErrorCode,
    InvalidRateLimitError,
    Panel,
    PartsDirCreateError,
    PartsDirOccupiedError,
    PluginRegistry,
    ReassignContext,
    SegpullError,
    load_plugins,
    parse_size,
)
from segpull._backend import Thread as BackendThread
from segpull._backend import run_parallel
from segpull.downloader import Segment, _Task
from segpull.errors import ConfigError, RetryLimitExceeded
from segpull.manager import DownloadManager
from segpull.result import DownloadResult
from segpull.net import (
    build_headers,
    filename_from_headers,
    filename_from_url,
    parse_content_range,
    parse_unsatisfied_range,
    request_headers,
    resolve_dest,
    sanitize_filename,
)
from segpull.progress import (
    ConsoleProgress,
    ProgressInfo,
    ThreadProgress,
    ThreadProgressSnapshot,
    format_bytes,
    format_eta,
    format_speed,
)
from segpull.state import (
    build_state,
    load_state,
    part_path,
    remove_state,
    same_dest,
    save_state,
    state_path,
)


class TestNetHelpers(unittest.TestCase):
    def test_sanitize_filename_blocks_traversal_and_reserved_names(self) -> None:
        self.assertEqual(sanitize_filename("../../etc/passwd"), "passwd")
        self.assertEqual(sanitize_filename(r"C:\temp\a?.bin"), "a_.bin")
        self.assertTrue(sanitize_filename("CON.txt").startswith("_"))
        self.assertTrue(sanitize_filename("nul").startswith("_"))
        self.assertEqual(sanitize_filename("..."), "download")
        self.assertEqual(sanitize_filename(None), "download")
        self.assertLessEqual(len(sanitize_filename("x" * 500 + ".zip")), 180)

    def test_filename_from_url_and_headers(self) -> None:
        self.assertEqual(filename_from_url("https://x.test/a/b/file.bin?q=1"), "file.bin")
        self.assertEqual(filename_from_url("https://x.test/"), "download")
        rfc5987 = "attachment; filename*=UTF-8''%E4%B8%AD%E6%96%87.txt"
        self.assertEqual(filename_from_headers({"Content-Disposition": rfc5987}), "中文.txt")
        plain = 'attachment; filename="report 2025.pdf"'
        self.assertEqual(filename_from_headers({"Content-Disposition": plain}), "report 2025.pdf")
        self.assertIsNone(filename_from_headers({}))

    def test_content_range_parsing(self) -> None:
        self.assertEqual(parse_content_range("bytes 0-99/1000"), (0, 99, 1000))
        self.assertEqual(parse_content_range("bytes 10-19/*"), (10, 19, None))
        self.assertIsNone(parse_content_range("nonsense"))
        self.assertEqual(parse_unsatisfied_range("bytes */1234"), 1234)
        self.assertIsNone(parse_unsatisfied_range(None))

    def test_headers_include_range_and_custom_values(self) -> None:
        config = DownloadConfig(headers={"X-Token": "abc"}, user_agent="unit-test")
        headers = build_headers(config)
        self.assertEqual(headers["X-Token"], "abc")
        self.assertEqual(headers["User-Agent"], "unit-test")
        ranged = request_headers(config, start=10, end=19)
        self.assertEqual(ranged["Range"], "bytes=10-19")
        self.assertEqual(ranged["X-Token"], "abc")

    def test_resolve_dest_file_and_directory(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            directory = root / "out"
            directory.mkdir()
            self.assertEqual(resolve_dest(directory, DownloadConfig(), "a.bin"), directory / "a.bin")
            self.assertEqual(resolve_dest(root / "x.bin", DownloadConfig(), "a.bin"), root / "x.bin")
            self.assertEqual(
                resolve_dest(None, DownloadConfig(download_dir=root), "a.bin"),
                root / "a.bin",
            )


class TestConfigValidation(unittest.TestCase):
    def test_explicit_config_values(self) -> None:
        config = DownloadConfig(
            chunk_size="2M",
            rate_limit="100K",
            threads="3",
            headers={"A": 1},
            retry_jitter="0.1",
        )
        self.assertEqual(config.chunk_size, 2 * 1024 * 1024)
        self.assertEqual(config.rate_limit, 100 * 1024)
        self.assertEqual(config.threads, 3)
        self.assertEqual(config.headers, {"A": "1"})
        self.assertAlmostEqual(config.retry_jitter, 0.1)

    def test_invalid_values_raise_config_error(self) -> None:
        bad_values = [
            {"thread_mode": "dynamic", "min_threads": 10, "max_threads": 2},
            {"retry_jitter": 1.5},
            {"timeout_ms": 0},
            {"max_retries": -1},
            {"retry_limit_per_minute": -1},
            {"headers": {"range": "bytes=0-1"}},
            {"expected_hash": "sha1:abcd", "hash_type": "sha256"},
        ]
        for values in bad_values:
            with self.subTest(values=values):
                with self.assertRaises(ConfigError):
                    DownloadConfig(**values)

    def test_custom_rule_must_be_callable(self) -> None:
        with self.assertRaises(ConfigError):
            DownloadConfig(thread_mode="custom")
        config = DownloadConfig(thread_mode="custom", thread_rule=lambda ctx: 2)
        self.assertEqual(config.thread_rule(None), 2)

    def test_retry_limit_per_minute_default_and_env(self) -> None:
        self.assertEqual(DownloadConfig().retry_limit_per_minute, 30)
        self.assertEqual(DownloadConfig(retry_limit_per_minute=0).retry_limit_per_minute, 0)
        with patch.dict(os.environ, {"SEGPULL_RETRY_LIMIT_PER_MINUTE": "7"}, clear=False):
            self.assertEqual(DownloadConfig.load(env=True).retry_limit_per_minute, 7)

    def test_retry_rate_window_enforced(self) -> None:
        task = _Task("https://example.com/file", DownloadConfig(retry_limit_per_minute=2))
        segment = Segment(index=1, start=0, end=10)
        task._check_retry_rate(segment)
        task._check_retry_rate(segment)
        with self.assertRaises(RetryLimitExceeded):
            task._check_retry_rate(segment)

    def test_retry_rate_zero_disables_window(self) -> None:
        task = _Task("https://example.com/file", DownloadConfig(retry_limit_per_minute=0))
        segment = Segment(index=1, start=0, end=10)
        for _ in range(5):
            task._check_retry_rate(segment)

    def test_rate_limit_zero_disables_limit(self) -> None:
        self.assertIsNone(DownloadConfig(rate_limit=0).rate_limit)
        self.assertIsNone(DownloadConfig(rate_limit="0").rate_limit)

    def test_low_speed_config_and_env(self) -> None:
        config = DownloadConfig(low_speed_limit="10K", low_speed_time=0.25)
        self.assertEqual(config.low_speed_limit, 10 * 1024)
        self.assertEqual(config.low_speed_time, 0.25)
        self.assertEqual(DownloadConfig().low_speed_limit, 0)
        with patch.dict(os.environ, {"SEGPULL_LOW_SPEED_LIMIT": "2M", "SEGPULL_LOW_SPEED_TIME": "3"}, clear=False):
            loaded = DownloadConfig.load(env=True)
        self.assertEqual(loaded.low_speed_limit, 2 * 1024 * 1024)
        self.assertEqual(loaded.low_speed_time, 3.0)
        with self.assertRaises(ConfigError):
            DownloadConfig(low_speed_limit=-1)
        with self.assertRaises(ConfigError):
            DownloadConfig(low_speed_time=0)

    def test_custom_rate_limiter_must_be_shared_object(self) -> None:
        class DummyLimiter:
            def wait(self, amount: int) -> None:
                pass

        limiter = DummyLimiter()
        self.assertIs(DownloadConfig(rate_limiter=limiter).rate_limiter, limiter)
        with self.assertRaises(ConfigError):
            DownloadConfig(rate_limiter=object())

    def test_parse_size_rejects_negative_and_unknown_units(self) -> None:
        for value in ("-1M", "12XB", ""):
            with self.subTest(value=value):
                with self.assertRaises(ConfigError):
                    parse_size(value)

    def test_invalid_rate_limit_has_specific_code(self) -> None:
        for value in (-1, "nonsense", True):
            with self.subTest(value=value):
                with self.assertRaises(InvalidRateLimitError) as caught:
                    DownloadConfig(rate_limit=value)
                self.assertEqual(caught.exception.code, ErrorCode.INVALID_RATE_LIMIT)
                self.assertTrue(caught.exception.hint)


class TestBatchRateLimit(unittest.TestCase):
    def test_manager_shares_one_limiter_across_files(self) -> None:
        seen: list[object] = []

        class FakeTask:
            def __init__(self, url: str, config: DownloadConfig) -> None:
                self.url = url
                self.config = config
                seen.append(config.rate_limiter)

            def run(self) -> DownloadResult:
                return DownloadResult(url=self.url, path=Path("fake.bin"), size=1, elapsed=0.0)

        with tempfile.TemporaryDirectory() as tmp, patch("segpull.manager._Task", FakeTask):
            manager = DownloadManager(DownloadConfig(rate_limit="1M"), concurrency=2)
            results = manager.download_all(["https://example.com/a", "https://example.com/b"], dest=tmp)

        self.assertEqual(len(results), 2)
        self.assertTrue(all(result.success for result in results))
        self.assertIsNotNone(seen[0])
        self.assertIs(seen[0], seen[1])


class TestErrorCodes(unittest.TestCase):
    def test_structured_error_has_code_hint_and_dict(self) -> None:
        error = ChecksumMismatchError("a" * 64, "b" * 64)
        self.assertIn("[SEGPULL_CHECKSUM_MISMATCH]", str(error))
        self.assertIn("处理建议", str(error))
        payload = error.to_dict()
        self.assertEqual(payload["code"], ErrorCode.CHECKSUM_MISMATCH)
        self.assertEqual(payload["details"]["algorithm"], "sha256")

    def test_path_and_disk_errors_have_actionable_codes(self) -> None:
        occupied = PartsDirOccupiedError("busy", path="C:/parts")
        self.assertEqual(occupied.code, ErrorCode.PARTS_DIR_OCCUPIED)
        self.assertEqual(occupied.path, "C:/parts")
        create = PartsDirCreateError("denied", path="C:/parts")
        self.assertEqual(create.code, ErrorCode.PARTS_DIR_CREATE_FAILED)
        disk = DiskSpaceInsufficientError(100, 10, path="C:/parts")
        self.assertEqual(disk.code, ErrorCode.DISK_SPACE_INSUFFICIENT)
        self.assertIn("need 100 bytes", disk.message)
        self.assertEqual(disk.details["available"], 10)

    def test_base_error_to_dict_is_stable(self) -> None:
        error = SegpullError("boom", code=ErrorCode.DOWNLOAD_FAILED, hint="retry")
        self.assertEqual(error.to_dict()["code"], ErrorCode.DOWNLOAD_FAILED)
        self.assertEqual(error.to_dict()["hint"], "retry")

    def test_timeout_is_normalised_to_network_code(self) -> None:
        task = _Task("https://example.com/file", DownloadConfig())
        error = task._finalize_error(TimeoutError("timed out"))
        self.assertEqual(error.code, ErrorCode.NETWORK_TIMEOUT)
        self.assertIn("timed out", error.message)


class TestStateHelpers(unittest.TestCase):
    def test_state_roundtrip_and_corruption(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            state_file = state_path(root, "file.bin")
            state = build_state(
                url="https://x.test/file.bin",
                final_url="https://x.test/file.bin",
                filename="file.bin",
                dest=root / "file.bin",
                total_size=100,
                etag='"v1"',
                last_modified=None,
                chunk_size=32,
                segments=[{"index": 0, "start": 0, "end": 31, "downloaded": 10, "completed": False}],
                expected_hash=None,
                hash_type="sha256",
            )
            save_state(state_file, state)
            loaded = load_state(state_file)
            self.assertIsNotNone(loaded)
            assert loaded is not None
            self.assertEqual(loaded["total_size"], 100)
            self.assertEqual(loaded["version"], 1)

            state_file.write_text("{broken", encoding="utf-8")
            self.assertIsNone(load_state(state_file))
            state_file.write_text('{"version": 999}', encoding="utf-8")
            self.assertIsNone(load_state(state_file))
            remove_state(state_file)
            self.assertFalse(state_file.exists())
            remove_state(state_file)  # idempotent

    def test_part_path_is_one_based(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertEqual(part_path(root, "a.bin", 0).name, "a.bin.part-1")
            self.assertEqual(part_path(root, "a.bin", 9).name, "a.bin.part-10")

    def test_same_dest_normalises_paths(self) -> None:
        self.assertTrue(same_dest("a/../b.bin", "b.bin"))
        self.assertFalse(same_dest("a.bin", "b.bin"))


class TestProgressHelpers(unittest.TestCase):
    def test_formatters(self) -> None:
        self.assertEqual(format_bytes(0), "0 B")
        self.assertEqual(format_bytes(1024), "1.0 KiB")
        self.assertEqual(format_bytes(None), "?")
        self.assertEqual(format_speed(0), "0 B/s")
        self.assertEqual(format_speed(2048), "2.0 KiB/s")
        self.assertEqual(format_eta(65), "01:05")
        self.assertEqual(format_eta(3661), "1:01:01")
        self.assertEqual(format_eta(None), "--:--")
        self.assertEqual(format_eta(float("nan")), "--:--")

    def test_thread_snapshot_serialisation(self) -> None:
        thread = ThreadProgress(
            thread_id=1,
            name="segpull-w0",
            status="downloading",
            segment=0,
            start=0,
            end=99,
            downloaded=50,
            total=100,
        )
        snapshot = ThreadProgressSnapshot(
            url="https://x.test/a",
            filename="a",
            status="downloading",
            downloaded=50,
            total=100,
            threads=[thread],
        )
        self.assertTrue(snapshot.active)
        self.assertEqual(snapshot.percent, 50.0)
        self.assertEqual(snapshot.active_threads, 1)
        payload = snapshot.as_dict()
        self.assertEqual(payload["threads"][0]["name"], "segpull-w0")
        self.assertEqual(payload["percent"], 50.0)
        self.assertFalse(ThreadProgressSnapshot(status="completed").active)
        self.assertFalse(ThreadProgressSnapshot(status="error").active)

    def test_console_progress_renders_done(self) -> None:
        from io import StringIO

        stream = StringIO()
        renderer = ConsoleProgress(stream=stream, interval=0.0)
        renderer(
            ProgressInfo(
                url="https://x.test/a",
                filename="a.bin",
                status="completed",
                downloaded=1024,
                total=1024,
                speed=2048.0,
                elapsed=1.0,
                checksum="abcd1234",
            )
        )
        output = stream.getvalue()
        self.assertIn("[done]", output)
        self.assertIn("a.bin", output)


class TestBackendEdgeCases(unittest.TestCase):
    def test_run_parallel_empty(self) -> None:
        self.assertEqual(run_parallel([], 4), [])

    def test_run_parallel_rejects_zero_workers(self) -> None:
        with self.assertRaises(ValueError):
            run_parallel([lambda: 1], 0)

    def test_thread_join_timeout_keeps_worker_alive(self) -> None:
        gate = threading.Event()
        worker = BackendThread(target=gate.wait, name="timeout-probe", daemon=True)
        worker.start()
        worker.join(timeout=0.01)
        self.assertTrue(worker.is_alive())
        gate.set()
        worker.join(2.0)
        self.assertFalse(worker.is_alive())

    def test_thread_start_twice_fails(self) -> None:
        worker = BackendThread(target=lambda: None, name="once", daemon=True)
        worker.start()
        worker.join(2.0)
        with self.assertRaises(RuntimeError):
            worker.start()


class TestPluginsAndPolicy(unittest.TestCase):
    """Validate the local plugin registry and policy configuration."""

    def test_load_plugin_module(self) -> None:
        """A .py plugin can register strategies, schedulers and panels."""
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sample_plugin.py"
            path.write_text(
                "def strategy(ctx):\n"
                "    return min(ctx.threads, 4)\n\n"
                "def scheduler(size, chunk, maximum):\n"
                "    return [(0, max(0, size - 1))]\n\n"
                "from segpull import Panel\n\n"
                "def register(registry):\n"
                "    registry.register_strategy('sample', strategy)\n"
                "    registry.register_scheduler('whole', scheduler)\n"
                "    registry.register_panel(Panel('demo', 'Demo', ('progress',)))\n",
                encoding="utf-8",
            )
            registry = load_plugins([tmp])
        self.assertEqual(registry.as_dict()["strategies"], ["sample"])
        self.assertEqual(registry.as_dict()["schedulers"], ["whole"])
        self.assertEqual(registry.as_dict()["panels"][0]["title"], "Demo")
        config = registry.apply_to(DownloadConfig(), strategy="sample", scheduler="whole")
        self.assertIsNotNone(config.reassign_func)
        self.assertIsNotNone(config.segment_scheduler)

    def test_plugin_errors_are_isolated(self) -> None:
        """A broken plugin is skipped, not fatal to startup."""
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "broken.py").write_text("raise RuntimeError('boom')\n", encoding="utf-8")
            registry = load_plugins([tmp])
        self.assertEqual(registry.strategies, {})

    def test_registry_rejects_unknown_selection(self) -> None:
        """Selecting an unregistered plugin surfaces a helpful error."""
        registry = PluginRegistry()
        with self.assertRaises(KeyError):
            registry.apply_to(DownloadConfig(), strategy="missing")

    def test_reassign_context_validation(self) -> None:
        """Reassignment thresholds must be fractions and timeouts non-negative."""
        with self.assertRaises(ConfigError):
            DownloadConfig(reassign_at=1.5)
        with self.assertRaises(ConfigError):
            DownloadConfig(stall_timeout_ms=-1)
        context = ReassignContext(
            url="https://x.test/a",
            filename="a",
            total_size=100,
            downloaded=50,
            fraction=0.5,
            threads=2,
            reason="test",
            config=DownloadConfig(),
        )
        self.assertEqual(context.fraction, 0.5)


if __name__ == "__main__":
    unittest.main()
