"""Exception hierarchy with stable, actionable error codes.

Every error surfaced by :mod:`segpull` derives from :class:`SegpullError` and
carries:

* ``code``: a stable machine-readable :class:`ErrorCode` value;
* ``hint``: a readable suggestion for the caller;
* ``details``: optional structured context (paths, byte counts, URLs).

The default policy is to raise the typed error.  Pass ``on_error=...`` to
:func:`segpull.download` or :meth:`segpull.Downloader.download` to handle it
yourself (for example, show a dialog or retry later).
"""

from __future__ import annotations

from enum import StrEnum
from typing import Any


class ErrorCode(StrEnum):
    """Stable error codes suitable for logs, UI and retry decisions."""

    PARTS_DIR_OCCUPIED = "SEGPULL_PARTS_DIR_OCCUPIED"
    PARTS_DIR_CREATE_FAILED = "SEGPULL_PARTS_DIR_CREATE_FAILED"
    DISK_SPACE_INSUFFICIENT = "SEGPULL_DISK_SPACE_INSUFFICIENT"
    CHECKSUM_MISMATCH = "SEGPULL_CHECKSUM_MISMATCH"
    NETWORK_TIMEOUT = "SEGPULL_NETWORK_TIMEOUT"
    INVALID_RATE_LIMIT = "SEGPULL_INVALID_RATE_LIMIT"
    CONFIG_ERROR = "SEGPULL_CONFIG_ERROR"
    PROBE_FAILED = "SEGPULL_PROBE_FAILED"
    RETRY_LIMIT = "SEGPULL_RETRY_LIMIT"
    INCOMPLETE_DOWNLOAD = "SEGPULL_INCOMPLETE_DOWNLOAD"
    SOURCE_CHANGED = "SEGPULL_SOURCE_CHANGED"
    RANGE_UNSUPPORTED = "SEGPULL_RANGE_UNSUPPORTED"
    CANCELLED = "SEGPULL_CANCELLED"
    DOWNLOAD_FAILED = "SEGPULL_DOWNLOAD_FAILED"


class SegpullError(Exception):
    """Base class for every error raised by segpull."""

    code: ErrorCode = ErrorCode.DOWNLOAD_FAILED
    default_hint: str = "查看日志中的 URL/路径和底层异常，确认网络、磁盘或权限后重试。"

    def __init__(
        self,
        message: str,
        *,
        code: ErrorCode | None = None,
        hint: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        """
        Store a readable message, stable code, suggestion and structured context.

        Args:
            message (str): 可读的错误消息。English: human-readable error message.
            code (ErrorCode | None, optional): 稳定错误码；为空时使用类默认值。English: stable error code; defaults to the class value. 默认：``None``；default: ``None``.
            hint (str | None, optional): 处理建议；为空时使用类默认建议。English: recovery hint; defaults to the class hint. 默认：``None``；default: ``None``.
            details (dict[str, Any] | None, optional): 结构化上下文（路径、字节数等）。English: structured context such as paths and byte counts. 默认：``None``；default: ``None``.
        """
        super().__init__(message)
        self.message = str(message)
        self.code = code if code is not None else type(self).code
        self.hint = type(self).default_hint if hint is None else hint
        self.details: dict[str, Any] = dict(details or {})

    def __str__(self) -> str:
        """Return ``[CODE] message`` plus the recovery hint."""
        text = f"[{self.code}] {self.message}"
        if self.hint:
            text += f"\n处理建议: {self.hint}"
        return text

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serialisable representation of this error."""
        return {
            "code": str(self.code),
            "message": self.message,
            "hint": self.hint,
            "details": dict(self.details),
        }


# Kept for code written against the pre-rename package names.
FastDownloaderError: type[SegpullError] = SegpullError
FastDLError: type[SegpullError] = SegpullError


class ConfigError(SegpullError, ValueError):
    """Raised when the configuration is invalid."""

    code = ErrorCode.CONFIG_ERROR
    default_hint = "检查 DownloadConfig 字段、配置文件或 SEGPULL_* 环境变量。"


class InvalidRateLimitError(ConfigError):
    """``rate_limit`` is not a non-negative byte rate."""

    code = ErrorCode.INVALID_RATE_LIMIT
    default_hint = 'rate_limit 必须是正整数或带单位字符串（如 "2M"）；0 表示不限速。'


class PartsDirOccupiedError(SegpullError):
    """The parts path exists but is not a writable directory."""

    code = ErrorCode.PARTS_DIR_OCCUPIED
    default_hint = "关闭正在占用该目录/文件的程序，或通过 part_dir 指定另一个可写目录。"

    def __init__(
        self,
        message: str,
        *,
        path: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        """
        Attach the offending parts path.

        Args:
            message (str): 可读的错误消息。English: human-readable error message.
            path (str | None, optional): 被占用的 part 目录路径。English: occupied parts path. 默认：``None``；default: ``None``.
            details (dict[str, Any] | None, optional): 额外结构化上下文。English: extra structured context. 默认：``None``；default: ``None``.
        """
        payload = dict(details or {})
        payload.setdefault("path", path)
        super().__init__(message, details=payload)
        self.path = path


class PartsDirCreateError(SegpullError):
    """The parts directory could not be created."""

    code = ErrorCode.PARTS_DIR_CREATE_FAILED
    default_hint = "确认父目录存在、磁盘可写，并检查杀毒软件/权限是否阻止创建目录。"

    def __init__(
        self,
        message: str,
        *,
        path: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        """
        Attach the parts path that could not be created.

        Args:
            message (str): 可读的错误消息。English: human-readable error message.
            path (str | None, optional): 创建失败的 part 目录路径。English: parts path that could not be created. 默认：``None``；default: ``None``.
            details (dict[str, Any] | None, optional): 额外结构化上下文。English: extra structured context. 默认：``None``；default: ``None``.
        """
        payload = dict(details or {})
        payload.setdefault("path", path)
        super().__init__(message, details=payload)
        self.path = path


class DiskSpaceInsufficientError(SegpullError):
    """There is not enough free disk space for the remaining bytes."""

    code = ErrorCode.DISK_SPACE_INSUFFICIENT
    default_hint = "清理磁盘或更换 download_dir/part_dir；续传前可删除不需要的分片。"

    def __init__(
        self,
        required: int,
        available: int,
        *,
        path: str | None = None,
        details: dict[str, Any] | None = None,
        message: str | None = None,
    ) -> None:
        """
        Attach required/free byte counts and the affected path.

        Args:
            required (int): 还需要写入的字节数。English: bytes still required.
            available (int): 当前可用字节数。English: bytes currently available.
            path (str | None, optional): 目标目录路径。English: destination directory path. 默认：``None``；default: ``None``.
            details (dict[str, Any] | None, optional): 额外结构化上下文。English: extra structured context. 默认：``None``；default: ``None``.
            message (str | None, optional): 自定义消息；为空时按字节数生成。English: custom message; generated from byte counts when omitted. 默认：``None``；default: ``None``.
        """
        payload = dict(details or {})
        payload.update({"required": required, "available": available, "path": path})
        text = message or (
            f"not enough disk space: need {required} bytes, "
            f"only {available} bytes free"
        )
        super().__init__(text, details=payload)
        self.required = required
        self.available = available
        self.path = path


class ProbeError(SegpullError):
    """Raised when the remote file cannot be inspected."""

    code = ErrorCode.PROBE_FAILED
    default_hint = "检查 URL、代理、TLS 证书和网络连接；签名链接过期时配置 url_refresher。"

    def __init__(
        self,
        message: str,
        *,
        status: int | None = None,
        retryable: bool = True,
        details: dict[str, Any] | None = None,
    ) -> None:
        """
        Store the optional HTTP status and whether a retry may help.

        Args:
            message (str): 可读的错误消息。English: human-readable error message.
            status (int | None, optional): 任务或线程状态。English: job or thread status. 默认：``None``；default: ``None``.
            retryable (bool, optional): 该错误是否可重试。English: whether the error can be retried. 默认：``True``；default: ``True``.
            details (dict[str, Any] | None, optional): 额外结构化上下文。English: extra structured context. 默认：``None``；default: ``None``.
        """
        payload = dict(details or {})
        payload.setdefault("status", status)
        super().__init__(message, details=payload)
        self.status = status
        self.retryable = retryable


class RangeNotSupported(SegpullError):
    """Raised internally when a server ignores a Range request."""

    code = ErrorCode.RANGE_UNSUPPORTED
    default_hint = "服务器不支持 Range；segpull 会自动回退单流，不需要手动处理。"


class SourceChangedError(SegpullError):
    """The remote file changed (size / ETag) while it was being downloaded."""

    code = ErrorCode.SOURCE_CHANGED
    default_hint = "远端文件已变化；删除旧分片/状态文件后重新下载，或确认 URL 是否指向固定版本。"


class RetryLimitExceeded(SegpullError):
    """All retry attempts for a request failed."""

    code = ErrorCode.RETRY_LIMIT
    default_hint = "调大 max_retries/retry_limit_per_minute 和 timeout_ms，或检查网络稳定性。"

    def __init__(
        self,
        message: str,
        *,
        url: str | None = None,
        attempts: int = 0,
        cause: BaseException | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        """
        Record the URL, attempt count and underlying cause.

        Args:
            message (str): 可读的错误消息。English: human-readable error message.
            url (str | None, optional): 下载地址。English: download URL. 默认：``None``；default: ``None``.
            attempts (int, optional): 已尝试次数。English: number of attempts made. 默认：``0``；default: ``0``.
            cause (BaseException | None, optional): 导致该异常的原始异常。English: original exception that caused this error. 默认：``None``；default: ``None``.
            details (dict[str, Any] | None, optional): 额外结构化上下文。English: extra structured context. 默认：``None``；default: ``None``.
        """
        payload = dict(details or {})
        payload.update({"url": url, "attempts": attempts})
        super().__init__(message, details=payload)
        self.url = url
        self.attempts = attempts
        self.cause = cause


class ChecksumMismatchError(SegpullError):
    """The downloaded file does not match the expected checksum."""

    code = ErrorCode.CHECKSUM_MISMATCH
    default_hint = "核对 expected_hash/hash_type；确认文件没有被代理或 CDN 修改后重新下载。"

    def __init__(
        self,
        expected: str,
        actual: str,
        *,
        algorithm: str = "sha256",
        details: dict[str, Any] | None = None,
    ) -> None:
        """
        Store the expected and actual digests plus the algorithm used.

        Args:
            expected (str): 期望值。English: expected value.
            actual (str): 实际值。English: actual value.
            algorithm (str, optional): 哈希算法名称。English: hash algorithm name. 默认：``'sha256'``；default: ``'sha256'``.
            details (dict[str, Any] | None, optional): 额外结构化上下文。English: extra structured context. 默认：``None``；default: ``None``.
        """
        message = f"{algorithm} checksum mismatch: expected {expected}, got {actual}"
        payload = dict(details or {})
        payload.update(
            {"expected": expected, "actual": actual, "algorithm": algorithm}
        )
        super().__init__(message, details=payload)
        self.expected = expected
        self.actual = actual
        self.algorithm = algorithm


class IncompleteDownloadError(SegpullError):
    """A part file or the merged file has an unexpected size."""

    code = ErrorCode.INCOMPLETE_DOWNLOAD
    default_hint = "保留分片并重试；若反复出现，删除分片和 .segpull-state.json 后重新下载。"


class DownloadCancelled(SegpullError):
    """The download was cancelled by the caller."""

    code = ErrorCode.CANCELLED
    default_hint = "这是调用方主动取消；重新调用 download 会从已有分片续传。"


class NetworkTimeoutError(SegpullError):
    """A socket/HTTP operation timed out."""

    code = ErrorCode.NETWORK_TIMEOUT
    default_hint = "调大 timeout_ms/stall_timeout_ms，降低线程数，或检查网络、代理和防火墙。"

    def __init__(
        self,
        message: str,
        *,
        url: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        """
        Attach the URL whose request timed out.

        Args:
            message (str): 可读的错误消息。English: human-readable error message.
            url (str | None, optional): 超时的下载地址。English: URL that timed out. 默认：``None``；default: ``None``.
            details (dict[str, Any] | None, optional): 额外结构化上下文。English: extra structured context. 默认：``None``；default: ``None``.
        """
        payload = dict(details or {})
        payload.setdefault("url", url)
        super().__init__(message, details=payload)
        self.url = url


class DownloadFailedError(SegpullError):
    """Wraps a lower-level failure with the URL and destination context."""

    code = ErrorCode.DOWNLOAD_FAILED
    default_hint = "查看 cause/日志中的底层异常，确认网络、磁盘和权限后重试。"

    def __init__(
        self,
        message: str,
        *,
        url: str,
        cause: BaseException | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        """
        Attach the failing URL and the underlying cause.

        Args:
            message (str): 可读的错误消息。English: human-readable error message.
            url (str): 下载地址。English: download URL.
            cause (BaseException | None, optional): 导致该异常的原始异常。English: original exception that caused this error. 默认：``None``；default: ``None``.
            details (dict[str, Any] | None, optional): 额外结构化上下文。English: extra structured context. 默认：``None``；default: ``None``.
        """
        payload = dict(details or {})
        payload.update({"url": url})
        super().__init__(message, details=payload)
        self.url = url
        self.cause = cause
