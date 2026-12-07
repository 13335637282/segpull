"""Thread backend selection: native C++ kernel when available, Python otherwise.

The native extension is optional.  ``pip install segpull`` still succeeds
when a C++ compiler is missing; in that case :data:`HAS_NATIVE` is ``False`` and
the pure-Python ``threading``/``ThreadPoolExecutor`` implementation is used.
"""

from __future__ import annotations

import importlib
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Sequence, TypeAlias

Worker: TypeAlias = Callable[[], Any]
Tasks: TypeAlias = Sequence[Worker]

try:  # pragma: no cover - the branch depends on the build machine
    _native_module: Any = importlib.import_module(f"{__package__}._native")
except Exception as exc:  # noqa: BLE001 - any import/load error means fallback
    _native_module = None
    backend_error: str | None = f"{type(exc).__name__}: {exc}"
else:
    backend_error: str | None = None


HAS_NATIVE: bool = _native_module is not None
"""True when the optional C++ worker kernel imported successfully."""

backend_name: str = "cpp" if HAS_NATIVE else "python"
"""``"cpp"`` or ``"python"``; useful in diagnostics and tests."""


if _native_module is not None:

    Thread: Any = _native_module.Thread
    """Native ``std::thread`` wrapper with a ``threading.Thread``-like API."""

    def run_parallel(tasks: Tasks, max_workers: int) -> list[Any]:
        """
        Run ``tasks`` on a native worker pool and preserve input order.

        Args:
            tasks (Tasks): 待执行的可调用任务列表。English: callables to execute.
            max_workers (int): 最大工作线程数。English: maximum number of worker threads.
        """

        return _native_module.run_parallel(tasks, max_workers)

else:

    Thread: Any = threading.Thread
    """Fallback :class:`threading.Thread`."""

    def run_parallel(tasks: Tasks, max_workers: int) -> list[Any]:
        """
        Run ``tasks`` on a :class:`ThreadPoolExecutor` fallback pool.

        Args:
            tasks (Tasks): 待执行的可调用任务列表。English: callables to execute.
            max_workers (int): 最大工作线程数。English: maximum number of worker threads.
        """

        if max_workers < 1:
            raise ValueError("max_workers must be >= 1")
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            return list(pool.map(lambda task: task(), tasks))


def backend_info() -> dict[str, str | bool | None]:
    """Return a small JSON-friendly description of the active backend."""

    return {
        "backend": backend_name,
        "native": HAS_NATIVE,
        "error": backend_error,
    }
