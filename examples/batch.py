"""Batch download several URLs concurrently, resuming on a later run."""

from __future__ import annotations

from fastdownloader import DownloadManager

URLS = [
    "https://example.com/a.bin",
    "https://example.com/b.bin",
    "https://example.com/c.bin",
]

manager = DownloadManager(concurrency=3)

results = manager.download_all(
    URLS,
    dest="downloads/",
    threads=4,
    thread_mode="dynamic",
    min_threads=2,
    max_threads=8,
    retry_backoff=0.5,
    rate_limit="4M",
    log_file="logs/batch.log",
    raise_on_error=False,
)

failed = [item for item in results if not item.success]
for item in results:
    state = "skipped" if item.skipped else ("ok" if item.success else "failed")
    print(f"{state:8} {item.url} -> {item.path} ({item.error or ''})")

raise SystemExit(1 if failed else 0)
