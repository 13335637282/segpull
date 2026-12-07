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
    ) -> None: ...

    def start(self) -> None:
        """Start the native worker exactly once."""

    def join(self, timeout: float | None = ...) -> None:
        """Wait until the worker finishes, or until ``timeout`` seconds."""

    def is_alive(self) -> bool:
        """Return whether the worker is currently running."""


def run_parallel(tasks: Sequence[Callable[[], Any]], max_workers: int) -> list[Any]:
    """Execute ``tasks`` on a native pool, returning results in input order."""
