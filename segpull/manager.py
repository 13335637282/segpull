"""Concurrent batch downloads across multiple URLs."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence, TypeAlias

from ._backend import run_parallel
from .config import DownloadConfig
from .downloader import _Task
from .errors import ConfigError
from .limiter import RateLimiter
from .logging_utils import configure_logging, get_logger
from .progress import ProgressInfo
from .result import DownloadResult

ProgressCallback: TypeAlias = Callable[[ProgressInfo], None]
StartCallback: TypeAlias = Callable[[int, str], None]
DoneCallback: TypeAlias = Callable[[int, DownloadResult], None]


class DownloadManager:
    """Download several URLs concurrently.

    Each URL is handled by an independent :class:`~segpull.downloader._Task`, so
    every file also uses its own worker pool.  Keep ``concurrency *
    config.threads`` within a sensible bound for your machine and network.

    Parameters
    ----------
    config:
        Base configuration copied for every URL.
    concurrency:
        Number of files downloaded at the same time (default ``3``).
    """

    def __init__(self, config: DownloadConfig | None = None, concurrency: int = 3) -> None:
        """
        Store the base config and validate the batch concurrency.

        Args:
            config (DownloadConfig | None, optional): 下载配置对象。English: download configuration object. 默认：``None``；default: ``None``.
            concurrency (int, optional): 同时下载的文件数量。English: number of files downloaded concurrently. 默认：``3``；default: ``3``.
        """
        self.config = config or DownloadConfig.load()
        if int(concurrency) < 1:
            raise ConfigError("concurrency must be >= 1")
        self.concurrency = int(concurrency)
        self.log = get_logger("manager")

    def download_all(
        self,
        urls: Iterable[str] | str,
        *,
        dest: str | Path | None = None,
        progress: ProgressCallback | None = None,
        on_file_start: StartCallback | None = None,
        on_file_done: DoneCallback | None = None,
        concurrency: int | None = None,
        raise_on_error: bool = False,
        **overrides: Any,
    ) -> list[DownloadResult]:
        """
        Download every URL and return results in the input order.

        For more than one URL, ``dest`` is treated as an output *directory*.
        For a single URL it follows the normal :class:`DownloadConfig.dest`
        rules (file or directory).  A failure is recorded in the corresponding
        :class:`DownloadResult` instead of aborting the whole batch; pass
        ``raise_on_error=True`` to raise the first failure after all files have
        been attempted.

        Args:
            urls (Iterable[str] | str): 下载地址列表。English: list of download URLs.
            dest (str | Path | None, optional): 目标文件或目录；为空时使用默认目录。English: destination file or directory; defaults to the configured directory. 默认：``None``；default: ``None``.
            progress (ProgressCallback | None, optional): 进度回调，接收 ProgressInfo。English: progress callback receiving a ProgressInfo. 默认：``None``；default: ``None``.
            on_file_start (StartCallback | None, optional): 单个文件开始下载时的回调。English: callback fired when one file starts. 默认：``None``；default: ``None``.
            on_file_done (DoneCallback | None, optional): 单个文件结束时的回调。English: callback fired when one file finishes. 默认：``None``；default: ``None``.
            concurrency (int | None, optional): 同时下载的文件数量。English: number of files downloaded concurrently. 默认：``None``；default: ``None``.
            raise_on_error (bool, optional): 是否在首个失败后抛出异常。English: whether to raise after the first failure. 默认：``False``；default: ``False``.
            **overrides (Any, optional): 覆盖 DownloadConfig 字段的额外参数。English: extra DownloadConfig field overrides. 默认：空字典；default: empty mapping.
        """

        if isinstance(urls, str):
            url_list = [urls]
        else:
            url_list = [str(url) for url in urls]
        if not url_list:
            return []
        if any(not url for url in url_list):
            raise ConfigError("URL list contains an empty URL")
        duplicates = sorted({url for url in url_list if url_list.count(url) > 1})
        if duplicates:
            raise ConfigError(f"duplicate URL(s) in batch: {', '.join(duplicates)}")

        base = self.config.copy(**overrides) if overrides else self.config
        single = len(url_list) == 1
        batch_dest = Path(dest) if dest is not None else None
        if not single:
            if batch_dest is not None:
                if batch_dest.exists() and not batch_dest.is_dir():
                    raise ConfigError(
                        f"dest must be a directory when downloading several URLs: {batch_dest}"
                    )
                batch_dir = batch_dest
            elif base.dest is not None:
                # A per-batch destination is always a directory.  Never let a
                # configured single-file dest make every URL race for one path.
                batch_dir = Path(base.dest)
            else:
                batch_dir = base.download_dir
            base = base.copy(dest=None, download_dir=batch_dir)
        elif batch_dest is not None:
            base = base.copy(dest=batch_dest)

        callback = progress if progress is not None else base.progress_callback
        workers = int(concurrency if concurrency is not None else self.concurrency)
        if workers < 1:
            raise ConfigError("concurrency must be >= 1")

        shared_limiter = base.rate_limiter
        if shared_limiter is None and base.rate_limit:
            shared_limiter = RateLimiter(
                base.rate_limit,
                burst=max(base.read_size, min(1024 * 1024, max(1, base.rate_limit // 2))),
            )

        configure_logging(base.log_file, base.log_level, base.log_console)
        self.log.info("Batch: %d file(s), %d at a time", len(url_list), min(workers, len(url_list)))
        started = time.monotonic()
        results: list[DownloadResult | None] = [None] * len(url_list)

        def run_one(index: int, url: str) -> DownloadResult:
            """
            Download one URL with its own config and turn failures into results.

            Args:
                index (int): 从 0 开始的索引。English: zero-based index.
                url (str): 下载地址。English: download URL.
            """
            task_config = base.copy(
                progress_callback=self._wrap_progress(index, len(url_list), callback),
                rate_limiter=shared_limiter,
            )
            if on_file_start is not None:
                try:
                    on_file_start(index, url)
                except Exception:  # noqa: BLE001 - callbacks are advisory
                    self.log.exception("on_file_start callback raised; ignoring")
            file_started = time.monotonic()
            try:
                return _Task(url, task_config).run()
            except Exception as exc:  # noqa: BLE001 - returned in the result
                return DownloadResult(
                    url=url,
                    path=None,
                    size=0,
                    elapsed=time.monotonic() - file_started,
                    error=exc,
                )

        pool_workers = max(1, min(workers, len(url_list)))
        tasks: list[Callable[[], DownloadResult]] = [
            (lambda i=index, u=url: run_one(i, u))
            for index, url in enumerate(url_list)
        ]
        raw_results = run_parallel(tasks, pool_workers)
        for index, result in enumerate(raw_results):
            results[index] = result
            if on_file_done is not None:
                try:
                    on_file_done(index, result)
                except Exception:  # noqa: BLE001 - callbacks are advisory
                    self.log.exception("on_file_done callback raised; ignoring")
            if result.success:
                self.log.info("Batch file %d/%d done: %s", index + 1, len(url_list), result.path)
            else:
                self.log.error(
                    "Batch file %d/%d failed: %s (%s)",
                    index + 1,
                    len(url_list),
                    url_list[index],
                    result.error,
                )

        final = [result for result in results if result is not None]
        failed = [result for result in final if not result.success]
        self.log.info(
            "Batch finished: %d/%d succeeded in %.2fs",
            len(final) - len(failed),
            len(final),
            time.monotonic() - started,
        )
        if raise_on_error and failed:
            assert failed[0].error is not None
            raise failed[0].error
        return final

    def _wrap_progress(
        self,
        index: int,
        count: int,
        callback: ProgressCallback | None,
    ) -> ProgressCallback | None:
        """
        Return a callback that stamps batch position fields onto updates.

        Args:
            index (int): 从 0 开始的索引。English: zero-based index.
            count (int): 任务总数。English: total number of jobs.
            callback (ProgressCallback | None): 回调函数。English: callback function.
        """
        if callback is None:
            return None

        def emit(info: ProgressInfo) -> None:
            """
            Stamp the zero-based batch position/count and forward the update.

            Args:
                info (ProgressInfo): 进度信息对象。English: progress information object.
            """
            info.file_index = index
            info.file_count = count
            callback(info)

        return emit
