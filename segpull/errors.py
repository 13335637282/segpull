"""Exception hierarchy used by :mod:`segpull`."""

from __future__ import annotations


class SegpullError(Exception):
    """Base class for all segpull errors."""


# Kept for code written against the pre-rename package names.
FastDownloaderError: type[SegpullError] = SegpullError
FastDLError: type[SegpullError] = SegpullError


class ConfigError(SegpullError, ValueError):
    """Raised when the configuration is invalid."""


class ProbeError(SegpullError):
    """Raised when the remote file cannot be inspected."""

    def __init__(
        self, message: str, *, status: int | None = None, retryable: bool = True
    ) -> None:
        """Store the optional HTTP status and whether a retry may help."""
        super().__init__(message)
        self.status = status
        self.retryable = retryable


class RangeNotSupported(SegpullError):
    """Raised internally when a server ignores a Range request."""


class SourceChangedError(SegpullError):
    """The remote file changed (size / ETag) while it was being downloaded."""


class RetryLimitExceeded(SegpullError):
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


class ChecksumMismatchError(SegpullError):
    """The downloaded file does not match the expected checksum."""

    def __init__(self, expected: str, actual: str, *, algorithm: str = "sha256") -> None:
        """Store the expected and actual digests plus the algorithm used."""
        super().__init__(
            f"{algorithm} checksum mismatch: expected {expected}, got {actual}"
        )
        self.expected = expected
        self.actual = actual
        self.algorithm = algorithm


class IncompleteDownloadError(SegpullError):
    """A part file or the merged file has an unexpected size."""


class DownloadCancelled(SegpullError):
    """The download was cancelled by the caller."""


class DownloadFailedError(SegpullError):
    """Wraps a lower-level failure with the URL and destination context."""

    def __init__(self, message: str, *, url: str, cause: BaseException | None = None) -> None:
        """Attach the failing URL and the underlying cause."""
        super().__init__(message)
        self.url = url
        self.cause = cause
