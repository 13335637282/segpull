"""Result objects returned by the downloader and the batch manager."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass
class DownloadResult:
    """Outcome of one download, including size, timing and error."""
    url: str
    path: Path | None
    size: int
    elapsed: float
    retries: int = 0
    skipped: bool = False
    checksum: str | None = None
    hash_type: str | None = None
    threads: int = 1
    final_url: str = ""
    redirects: tuple[str, ...] = ()
    error: BaseException | None = None

    @property
    def success(self) -> bool:
        """Return whether the download completed without an error."""
        return self.error is None

    @property
    def attempts(self) -> int:
        """Return the total try count: initial attempt plus retries."""
        return 1 + self.retries

    def raise_for_status(self) -> "DownloadResult":
        """Raise the stored error if present, otherwise return ``self``."""
        if self.error is not None:
            raise self.error
        return self
