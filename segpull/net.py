"""HTTP probing and small networking helpers (standard library only)."""

from __future__ import annotations

import email.message
import http.client
import os
import re
import ssl
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Optional

from .config import DownloadConfig
from .errors import ProbeError

_CONTENT_RANGE_RE: re.Pattern[str] = re.compile(r"bytes\s+(\d+)-(\d+)/(\d+|\*)", re.I)
_UNSATISFIED_RANGE_RE: re.Pattern[str] = re.compile(r"bytes\s+\*/(\d+)", re.I)
_INVALID_WIN_CHARS: re.Pattern[str] = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
_WIN_RESERVED: set[str] = {
    "con", "prn", "aux", "nul",
    *(f"com{i}" for i in range(1, 10)),
    *(f"lpt{i}" for i in range(1, 10)),
}


class _RedirectRecorder(urllib.request.HTTPRedirectHandler):
    """Record every redirect target while still using urllib's redirect logic."""

    def __init__(self) -> None:
        """Create an empty redirect chain."""
        self.chain: list[str] = []

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Mapping[str, str],
        newurl: str,
    ) -> urllib.request.Request | None:
        """
        Remember the absolute target before delegating to urllib.

        Args:
            req (urllib.request.Request): 当前 HTTP 请求对象。English: current HTTP request object.
            fp (Any): 响应文件对象。English: response file object.
            code (int): HTTP 状态码。English: HTTP status code.
            msg (str): HTTP 状态消息。English: HTTP status message.
            headers (Mapping[str, str]): HTTP 头映射。English: HTTP header mapping.
            newurl (str): 重定向后的新 URL。English: new URL after redirection.
        """
        target = urllib.parse.urljoin(req.full_url, newurl)
        if not self.chain or self.chain[-1] != target:
            self.chain.append(target)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


@dataclass
class SourceInfo:
    """Result of probing a remote URL."""

    url: str
    final_url: str
    filename: str
    size: int | None
    supports_ranges: bool
    etag: str | None = None
    last_modified: str | None = None
    content_type: str | None = None
    status: int | None = None
    redirects: tuple[str, ...] = ()

    @property
    def resumable(self) -> bool:
        """Return whether the source can be resumed from a known size."""
        return bool(self.supports_ranges and self.size is not None)


def make_opener(*, proxy: str | None = None, verify_tls: bool = True) -> urllib.request.OpenerDirector:
    """
    Build a urllib opener with optional proxy, TLS and redirect history.

    Args:
        proxy (str | None, optional): HTTP 代理 URL；为空时使用环境代理。English: HTTP proxy URL; empty uses environment proxies. 默认：``None``；default: ``None``.
        verify_tls (bool, optional): 是否校验 TLS 证书。English: whether to verify TLS certificates. 默认：``True``；default: ``True``.
    """
    handlers: list[urllib.request.BaseHandler] = []
    if proxy:
        handlers.append(urllib.request.ProxyHandler({"http": proxy, "https": proxy}))
    if not verify_tls:
        context = ssl._create_unverified_context()  # noqa: SLF001 - intentional opt-out
        handlers.append(urllib.request.HTTPSHandler(context=context))
    recorder = _RedirectRecorder()
    handlers.append(recorder)
    opener = urllib.request.build_opener(*handlers)
    setattr(opener, "segpull_redirects", recorder.chain)
    return opener


def build_headers(config: DownloadConfig) -> dict[str, str]:
    """
    Build base request headers without any Range header.

    Args:
        config (DownloadConfig): 下载配置对象。English: download configuration object.
    """
    headers = {
        "User-Agent": config.user_agent,
        "Accept": "*/*",
        # Range correctness requires byte-for-byte content; transparent
        # compression would invalidate offsets.
        "Accept-Encoding": "identity",
    }
    headers.update(config.headers)
    return headers


def sanitize_filename(name: str | None, default: str = "download") -> str:
    """
    Turn a remote name into a safe local file name.

    Args:
        name (str | None): 名称。English: name.
        default (str, optional): 无法推断时使用的默认文件名。English: fallback filename when none can be inferred. 默认：``'download'``；default: ``'download'``.
    """

    if not name:
        return default
    name = urllib.parse.unquote(str(name))
    name = name.replace("\\", "/")
    name = name.rsplit("/", 1)[-1]
    name = _INVALID_WIN_CHARS.sub("_", name).strip().strip(".")
    if not name or name in {".", ".."}:
        return default
    stem, dot, suffix = name.partition(".")
    if stem.lower() in _WIN_RESERVED:
        name = f"_{name}"
    if len(name) > 180:
        suffix = Path(name).suffix[:20]
        name = name[: 180 - len(suffix)] + suffix
    return name or default


def filename_from_url(url: str, default: str = "download") -> str:
    """
    Derive a sanitised filename from the URL path.

    Args:
        url (str): 下载地址。English: download URL.
        default (str, optional): 无法推断时使用的默认文件名。English: fallback filename when none can be inferred. 默认：``'download'``；default: ``'download'``.
    """
    path = urllib.parse.urlparse(url).path
    return sanitize_filename(urllib.parse.unquote(path.rsplit("/", 1)[-1]), default)


def filename_from_headers(headers: Mapping[str, str] | email.message.Message) -> str | None:
    """
    Extract a filename from ``Content-Disposition``, if present.

    Args:
        headers (Mapping[str, str] | email.message.Message): HTTP 头映射。English: HTTP header mapping.
    """
    raw = headers.get("Content-Disposition") or headers.get("content-disposition")
    if not raw:
        return None
    # RFC 5987: filename*=UTF-8''%E4%B8%AD%E6%96%87.txt
    match = re.search(r"filename\*\s*=\s*([^;]+)", raw, re.I)
    if match:
        value = match.group(1).strip().strip('"')
        parts = value.split("'", 2)
        candidate = parts[2] if len(parts) == 3 else value
        candidate = urllib.parse.unquote(candidate)
        if candidate:
            return sanitize_filename(candidate)
    # Plain quoted or unquoted filename. The Message helper handles RFC 2231
    # continuations; fall back to a regex for simplicity.
    message = email.message.Message()
    message["Content-Disposition"] = raw
    try:
        candidate = message.get_filename()
    except Exception:  # pragma: no cover - defensive
        candidate = None
    if not candidate:
        match = re.search(r'filename\s*=\s*"((?:[^"\\]|\\.)*)"', raw, re.I)
        if match:
            candidate = match.group(1)
        else:
            match = re.search(r"filename\s*=\s*([^;]+)", raw, re.I)
            candidate = match.group(1).strip() if match else None
    if candidate:
        return sanitize_filename(candidate)
    return None


def parse_content_range(value: str | None) -> tuple[int, int, int | None] | None:
    """
    Parse a ``bytes start-end/total`` Content-Range value.

    Args:
        value (str | None): 待解析或格式化的值。English: value to parse or format.
    """
    if not value:
        return None
    match = _CONTENT_RANGE_RE.search(value)
    if match:
        start = int(match.group(1))
        end = int(match.group(2))
        total = None if match.group(3) == "*" else int(match.group(3))
        return start, end, total
    return None


def parse_unsatisfied_range(value: str | None) -> int | None:
    """
    Parse a ``bytes */total`` unsatisfied-range value.

    Args:
        value (str | None): 待解析或格式化的值。English: value to parse or format.
    """
    if not value:
        return None
    match = _UNSATISFIED_RANGE_RE.search(value)
    return int(match.group(1)) if match else None


def _int_header(headers: Mapping[str, str], name: str) -> int | None:
    """
    Read an integer header, returning ``None`` when missing or invalid.

    Args:
        headers (Mapping[str, str]): HTTP 头映射。English: HTTP header mapping.
        name (str): 名称。English: name.
    """
    raw = headers.get(name)
    if raw is None:
        return None
    try:
        return int(str(raw).strip())
    except (TypeError, ValueError):
        return None


def _accepts_ranges(headers: Mapping[str, str]) -> bool:
    """
    Return whether ``Accept-Ranges`` advertises byte ranges.

    Args:
        headers (Mapping[str, str]): HTTP 头映射。English: HTTP header mapping.
    """
    raw = headers.get("Accept-Ranges")
    return bool(raw and "bytes" in str(raw).lower())


def _info_from_response(
    response: http.client.HTTPResponse,
    *,
    url: str,
    status: int | None = None,
    forced_size: int | None = None,
    supports_ranges: bool | None = None,
    redirects: tuple[str, ...] = (),
) -> SourceInfo:
    """
    Build :class:`SourceInfo` from a live response's headers and URL.

    Args:
        response (http.client.HTTPResponse): HTTP 响应对象。English: HTTP response object.
        url (str): 下载地址。English: download URL.
        status (int | None, optional): 任务或线程状态。English: job or thread status. 默认：``None``；default: ``None``.
        forced_size (int | None, optional): 强制覆盖的文件大小；0 表示自动。English: forced file size; 0 means automatic. 默认：``None``；default: ``None``.
        supports_ranges (bool | None, optional): 是否强制声明支持 Range。English: whether to force the Range capability flag. 默认：``None``；default: ``None``.
        redirects (tuple[str, ...], optional): 重定向链（从原始地址到最终地址）。English: redirect chain from the original to the final URL. 默认：``()``；default: ``()``.
    """
    headers = response.headers
    final_url = response.geturl()
    size = forced_size if forced_size is not None else _int_header(headers, "Content-Length")
    content_range = parse_content_range(headers.get("Content-Range"))
    ranges = supports_ranges if supports_ranges is not None else _accepts_ranges(headers)
    if content_range is not None:
        ranges = True
        if content_range[2] is not None:
            size = content_range[2]
    disposition_name = filename_from_headers(headers)
    filename = disposition_name or filename_from_url(final_url)
    return SourceInfo(
        url=url,
        final_url=final_url,
        filename=filename,
        size=size,
        supports_ranges=bool(ranges),
        etag=headers.get("ETag"),
        last_modified=headers.get("Last-Modified"),
        content_type=headers.get("Content-Type"),
        status=status if status is not None else getattr(response, "status", None),
        redirects=redirects,
    )


def _current_redirects(opener: urllib.request.OpenerDirector) -> tuple[str, ...]:
    """
    Return the redirect targets recorded by this opener.

    Args:
        opener (urllib.request.OpenerDirector): urllib 请求 opener。English: urllib request opener.
    """
    return tuple(getattr(opener, "segpull_redirects", ()) or ())


def probe(
    url: str,
    config: DownloadConfig,
    *,
    opener: urllib.request.OpenerDirector | None = None,
    timeout: float | None = None,
) -> SourceInfo:
    """
    Inspect a URL (HEAD, then a 1-byte GET) and return its metadata.

    Args:
        url (str): 下载地址。English: download URL.
        config (DownloadConfig): 下载配置对象。English: download configuration object.
        opener (urllib.request.OpenerDirector | None, optional): urllib 请求 opener。English: urllib request opener. 默认：``None``；default: ``None``.
        timeout (float | None, optional): 超时时间（秒）。English: timeout in seconds. 默认：``None``；default: ``None``.
    """

    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in {"http", "https"}:
        raise ProbeError(f"unsupported URL scheme {parsed.scheme!r} (only http/https)")
    if not parsed.netloc:
        raise ProbeError(f"invalid URL: {url!r}")

    opener = opener or make_opener(proxy=config.proxy, verify_tls=config.verify_tls)
    chain = getattr(opener, "segpull_redirects", None)
    if isinstance(chain, list):
        chain.clear()
    headers = build_headers(config)
    timeout_s = timeout if timeout is not None else config.timeout_ms / 1000.0

    head_info: SourceInfo | None = None
    head_error: Exception | None = None
    try:
        request = urllib.request.Request(url, headers=headers, method="HEAD")
        with opener.open(request, timeout=timeout_s) as response:
            head_info = _info_from_response(
                response, url=url, redirects=_current_redirects(opener)
            )
    except urllib.error.HTTPError as exc:
        head_error = exc
        code = exc.code
        try:
            exc.close()
        except Exception:  # pragma: no cover
            pass
        if code not in {400, 401, 403, 405, 406, 501}:
            raise ProbeError(
                f"HEAD {url} failed with HTTP {code}",
                status=code,
                retryable=code in {408, 425, 429} or code >= 500,
            ) from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise ProbeError(f"cannot reach {url}: {exc}") from exc

    if head_info is not None:
        if head_info.size == 0:
            return head_info
        if head_info.size is not None and head_info.supports_ranges:
            return head_info

    # Either HEAD was rejected or it did not advertise byte ranges. Issue a
    # one-byte ranged GET, which many servers support even without the header.
    range_headers = dict(headers)
    range_headers["Range"] = "bytes=0-0"
    try:
        request = urllib.request.Request(url, headers=range_headers, method="GET")
        with opener.open(request, timeout=timeout_s) as response:
            status = getattr(response, "status", None)
            if status == 206:
                info = _info_from_response(
                    response,
                    url=url,
                    status=status,
                    supports_ranges=True,
                    redirects=_current_redirects(opener),
                )
                if info.size is None:
                    content_range = parse_content_range(response.headers.get("Content-Range"))
                    if content_range and content_range[2] is not None:
                        info.size = content_range[2]
                info.filename = filename_from_headers(response.headers) or (
                    head_info.filename if head_info else info.filename
                )
                return info
            if status == 200:
                size = _int_header(response.headers, "Content-Length")
                info = _info_from_response(
                    response,
                    url=url,
                    status=status,
                    forced_size=size,
                    supports_ranges=False,
                    redirects=_current_redirects(opener),
                )
                info.filename = filename_from_headers(response.headers) or (
                    head_info.filename if head_info else info.filename
                )
                return info
            raise ProbeError(
                f"unexpected HTTP status {status} while probing {url}",
                status=status,
                retryable=status is None or status >= 500,
            )
    except urllib.error.HTTPError as exc:
        if exc.code == 416:
            total = parse_unsatisfied_range(exc.headers.get("Content-Range"))
            if total is not None:
                return SourceInfo(
                    url=url,
                    final_url=exc.geturl() or url,
                    filename=head_info.filename if head_info else filename_from_url(url),
                    size=total,
                    supports_ranges=True,
                    etag=exc.headers.get("ETag") or (head_info.etag if head_info else None),
                    last_modified=exc.headers.get("Last-Modified")
                    or (head_info.last_modified if head_info else None),
                    content_type=head_info.content_type if head_info else None,
                    status=416,
                    redirects=_current_redirects(opener),
                )
        detail = f" (HEAD also failed: {head_error})" if head_error else ""
        raise ProbeError(
            f"GET probe for {url} failed with HTTP {exc.code}{detail}",
            status=exc.code,
            retryable=exc.code in {408, 425, 429} or exc.code >= 500,
        ) from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise ProbeError(f"cannot reach {url}: {exc}") from exc


def request_headers(config: DownloadConfig, *, start: int | None = None, end: int | None = None) -> dict[str, str]:
    """
    Build headers for an optional byte-range request.

    Args:
        config (DownloadConfig): 下载配置对象。English: download configuration object.
        start (int | None, optional): 起始字节偏移（包含）。English: inclusive start byte offset. 默认：``None``；default: ``None``.
        end (int | None, optional): 结束字节偏移（包含）。English: inclusive end byte offset. 默认：``None``；default: ``None``.
    """
    headers = build_headers(config)
    if start is not None and end is not None:
        headers["Range"] = f"bytes={start}-{end}"
    return headers


def is_timeout_error(exc: BaseException) -> bool:
    """
    Return whether an exception represents a socket timeout.

    Args:
        exc (BaseException): 捕获到的异常对象。English: captured exception object.
    """
    if isinstance(exc, TimeoutError):
        return True
    reason = getattr(exc, "reason", None)
    if isinstance(reason, TimeoutError):
        return True
    text = str(exc).lower()
    return "timed out" in text or "timeout" in text


def is_expired_error(exc: BaseException) -> bool:
    """
    Return whether an HTTP error suggests an expired signed URL.

    Args:
        exc (BaseException): 捕获到的异常对象。English: captured exception object.
    """
    code = getattr(exc, "code", None)
    return code in {401, 403, 410}


def open_url(
    opener: urllib.request.OpenerDirector,
    url: str,
    headers: Mapping[str, str],
    timeout: float,
) -> http.client.HTTPResponse:
    """
    Open a GET request with an existing opener and header mapping.

    Args:
        opener (urllib.request.OpenerDirector): urllib 请求 opener。English: urllib request opener.
        url (str): 下载地址。English: download URL.
        headers (Mapping[str, str]): HTTP 头映射。English: HTTP header mapping.
        timeout (float): 超时时间（秒）。English: timeout in seconds.
    """
    request = urllib.request.Request(url, headers=dict(headers), method="GET")
    return opener.open(request, timeout=timeout)


def resolve_dest(dest: str | Path | None, config: DownloadConfig, remote_name: str) -> Path:
    """
    Resolve the final destination path from a file/dir hint.

    Args:
        dest (str | Path | None): 目标文件或目录；为空时使用默认目录。English: destination file or directory; defaults to the configured directory.
        config (DownloadConfig): 下载配置对象。English: download configuration object.
        remote_name (str): 远端文件名。English: remote filename.
    """

    filename = sanitize_filename(remote_name)
    hint = Path(dest) if dest is not None else config.dest
    if hint is None:
        base = config.download_dir
        return base / filename
    hint = Path(hint)
    raw = str(hint)
    looks_like_dir = raw.endswith(("/", "\\")) or hint.is_dir()
    if looks_like_dir:
        return hint / filename
    return hint


def ensure_parent(path: Path) -> None:
    """
    Create the parent directory of ``path`` when needed.

    Args:
        path (Path): 文件系统路径。English: filesystem path.
    """
    path.parent.mkdir(parents=True, exist_ok=True)


def display_path(path: Path | None) -> str:
    """
    Return ``path`` as text, or an empty string for ``None``.

    Args:
        path (Path | None): 文件系统路径。English: filesystem path.
    """
    if path is None:
        return ""
    try:
        return os.fspath(path)
    except TypeError:  # pragma: no cover
        return str(path)
