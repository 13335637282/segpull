"""Exception hierarchy used by :mod:`fastdownloader`."""

from __future__ import annotations


class FastDownloaderError(Exception):
    """Base class for all fastdownloader errors."""


# Kept for code written against the pre-rename package name.
FastDLError: type[FastDownloaderError] = FastDownloaderError


class ConfigError(FastDownloaderError, ValueError):
    """Raised when the configuration is invalid."""


class ProbeError(FastDownloaderError):
    """Raised when the remote file cannot be inspected."""

    def __init__(
        self, message: str, *, status: int | None = None, retryable: bool = True
    ) -> None:
        """Store the optional HTTP status and whether a retry may help."""
        super().__init__(message)
        self.status = status
        self.retryable = retryable


class RangeNotSupported(FastDownloaderError):
    """Raised internally when a server ignores a Range request."""


class SourceChangedError(FastDownloaderError):
    """The remote file changed (size / ETag) while it was being downloaded."""


class RetryLimitExceeded(FastDownloaderError):
    """All retry attempts for a request failed."""

    def __init__(
        self,
        message: str,
        *,
        url: str | None = None,
        attempts: int = 0,
        cause: BaseException | None = None,
    ) -> None:
        """Record the URL, attempt count and underlying cause."""
        super().__init__(message)
        self.url = url
        self.attempts = attempts
        self.cause = cause


class ChecksumMismatchError(FastDownloaderError):
    """The downloaded file does not match the expected checksum."""

    def __init__(self, expected: str, actual: str, *, algorithm: str = "sha256") -> None:
        """Store the expected and actual digests plus the algorithm used."""
        super().__init__(
            f"{algorithm} checksum mismatch: expected {expected}, got {actual}"
        )
        self.expected = expected
        self.actual = actual
        self.algorithm = algorithm


class IncompleteDownloadError(FastDownloaderError):
    """A part file or the merged file has an unexpected size."""


class DownloadCancelled(FastDownloaderError):
    """The download was cancelled by the caller."""


class DownloadFailedError(FastDownloaderError):
    """Wraps a lower-level failure with the URL and destination context."""

    def __init__(self, message: str, *, url: str, cause: BaseException | None = None) -> None:
        """Attach the failing URL and the underlying cause."""
        super().__init__(message)
        self.url = url
        self.cause = cause
