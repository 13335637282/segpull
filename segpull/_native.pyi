"""Type stub for the optional C++ worker kernel."""

from typing import Any, Callable, Sequence

__version__: str
backend: str


class Thread:
    """A native ``std::thread`` wrapper executing a Python callable."""

    name: str
    ident: int | None
    daemon: bool

    def __init__(
        self,
        target: Callable[[], Any],
        name: str = ...,
        daemon: bool = ...,
    ) -> None:
        """Create a native worker.

        Args:
            target (Callable[[], Any]): 线程启动后执行的可调用对象。English: callable executed by the worker.
            name (str, optional): 线程名称。English: thread name. 默认：``"segpull-native"``；default: ``"segpull-native"``.
            daemon (bool, optional): 是否作为守护线程。English: whether the thread is daemonic. 默认：``True``；default: ``True``.
        """

    def start(self) -> None:
        """Start the native worker exactly once."""

    def join(self, timeout: float | None = ...) -> None:
        """Wait until the worker finishes, or until ``timeout`` seconds.

        Args:
            timeout (float | None, optional): 最长等待秒数。English: maximum seconds to wait. 默认：``None``；default: ``None``.
        """

    def is_alive(self) -> bool:
        """Return whether the worker is currently running."""


def run_parallel(tasks: Sequence[Callable[[], Any]], max_workers: int) -> list[Any]:
    """Execute ``tasks`` on a native pool, returning results in input order.

    Args:
        tasks (Sequence[Callable[[], Any]]): 待执行任务列表。English: callables to execute.
        max_workers (int): 最大工作线程数。English: maximum number of worker threads.
    """
