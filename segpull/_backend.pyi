"""Type stub for the optional native/Python thread backend selection."""

from typing import Any, Callable, Sequence, TypeAlias

Worker: TypeAlias = Callable[[], Any]
Tasks: TypeAlias = Sequence[Worker]

HAS_NATIVE: bool
backend_name: str
backend_error: str | None


class Thread:
    """Common thread interface implemented by C++ or ``threading``."""

    name: str
    ident: int | None
    daemon: bool

    def __init__(
        self,
        target: Callable[[], Any],
        name: str = ...,
        daemon: bool = ...,
    ) -> None:
        """Create a worker on the selected backend.

        Args:
            target (Callable[[], Any]): 线程执行的可调用对象。English: callable executed by the worker.
            name (str, optional): 线程名称。English: thread name. 默认：``"segpull"``；default: ``"segpull"``.
            daemon (bool, optional): 是否作为守护线程。English: whether the thread is daemonic. 默认：``True``；default: ``True``.
        """

    def start(self) -> None:
        """Start the worker."""

    def join(self, timeout: float | None = ...) -> None:
        """Wait for the worker.

        Args:
            timeout (float | None, optional): 最长等待秒数。English: maximum seconds to wait. 默认：``None``；default: ``None``.
        """

    def is_alive(self) -> bool:
        """Return whether the worker is still running."""


def run_parallel(tasks: Tasks, max_workers: int) -> list[Any]:
    """Run callables on the selected backend and preserve input order.

    Args:
        tasks (Tasks): 待执行任务列表。English: callables to execute.
        max_workers (int): 最大工作线程数。English: maximum number of worker threads.
    """


def backend_info() -> dict[str, str | bool | None]:
    """Describe the selected backend."""
