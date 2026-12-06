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
    ) -> None: ...

    def start(self) -> None:
        """Start the worker."""

    def join(self, timeout: float | None = ...) -> None:
        """Wait for the worker."""

    def is_alive(self) -> bool:
        """Return whether the worker is still running."""


def run_parallel(tasks: Tasks, max_workers: int) -> list[Any]:
    """Run callables on the selected backend and preserve input order."""


def backend_info() -> dict[str, str | bool | None]:
    """Describe the selected backend."""
