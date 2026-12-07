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
        """
        Store the optional HTTP status and whether a retry may help.

        Args:
            message (str): 错误消息。English: error message.
            status (int | None, optional): 任务或线程状态。English: job or thread status. 默认：``None``；default: ``None``.
            retryable (bool, optional): 该错误是否可重试。English: whether the error can be retried. 默认：``True``；default: ``True``.
        """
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
        """
        Record the URL, attempt count and underlying cause.

        Args:
            message (str): 错误消息。English: error message.
            url (str | None, optional): 下载地址。English: download URL. 默认：``None``；default: ``None``.
            attempts (int, optional): 已尝试次数。English: number of attempts made. 默认：``0``；default: ``0``.
            cause (BaseException | None, optional): 导致该异常的原始异常。English: original exception that caused this error. 默认：``None``；default: ``None``.
        """
        super().__init__(message)
        self.url = url
        self.attempts = attempts
        self.cause = cause


class ChecksumMismatchError(SegpullError):
    """The downloaded file does not match the expected checksum."""

    def __init__(self, expected: str, actual: str, *, algorithm: str = "sha256") -> None:
        """
        Store the expected and actual digests plus the algorithm used.

        Args:
            expected (str): 期望值。English: expected value.
            actual (str): 实际值。English: actual value.
            algorithm (str, optional): 哈希算法名称。English: hash algorithm name. 默认：``'sha256'``；default: ``'sha256'``.
        """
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
        """
        Attach the failing URL and the underlying cause.

        Args:
            message (str): 错误消息。English: error message.
            url (str): 下载地址。English: download URL.
            cause (BaseException | None, optional): 导致该异常的原始异常。English: original exception that caused this error. 默认：``None``；default: ``None``.
        """
        super().__init__(message)
        self.url = url
        self.cause = cause
