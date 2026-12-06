"""Download one file with a progress bar and checksum verification."""

from __future__ import annotations

from fastdownloader import ConsoleProgress, download

URL = "https://example.com/big.iso"

result = download(
    URL,
    dest="downloads/",
    threads=8,
    chunk_size="4M",
    timeout_ms=3000,
    max_retries=5,
    progress=ConsoleProgress(),
    log_file="logs/fastdownloader.log",
    log_level="INFO",
)

print(f"saved: {result.path} ({result.size} bytes in {result.elapsed:.1f}s)")
if result.checksum:
    print(f"{result.hash_type}: {result.checksum}")
