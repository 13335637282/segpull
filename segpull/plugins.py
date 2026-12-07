"""Small, trusted plugin registry for strategies, schedulers and UI panels.

Plugins are ordinary ``.py`` files discovered from user directories.  They do
not run in a sandbox: only load plugins you trust.  A plugin module may expose
either ``register(registry)`` or a ``PLUGIN`` mapping with ``strategy``,
``scheduler`` and ``panels`` keys.
"""

from __future__ import annotations

import importlib.util
import os
import sys
from dataclasses import dataclass, field
from pathlib import Path
from types import ModuleType
from typing import Any, Callable, Iterable

from .config import DownloadConfig, ReassignContext
from .logging_utils import get_logger

logger = get_logger(__name__)

Strategy = Callable[[ReassignContext], int | None]
Scheduler = Callable[[int, int, int], list[tuple[int, int]]]


@dataclass(frozen=True)
class Panel:
    """A UI panel descriptor contributed by a plugin."""

    id: str
    title: str
    fields: tuple[str, ...] = ()
    description: str = ""
    source: str = ""

    def as_dict(self) -> dict[str, Any]:
        """Return a JSON-friendly descriptor."""
        return {
            "id": self.id,
            "title": self.title,
            "fields": list(self.fields),
            "description": self.description,
            "source": self.source,
        }


@dataclass
class PluginRegistry:
    """Collects extension points without coupling them to the downloader."""

    strategies: dict[str, Strategy] = field(default_factory=dict)
    schedulers: dict[str, Scheduler] = field(default_factory=dict)
    panels: list[Panel] = field(default_factory=list)
    loaded: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def register_strategy(self, name: str, func: Strategy) -> None:
        """
        Register a reassignment strategy.

        Args:
            name (str): 名称。English: name.
            func (Strategy): 可调用的策略或调度器。English: callable strategy or scheduler.
        """
        if not callable(func):
            raise TypeError("strategy must be callable")
        self.strategies[str(name)] = func

    def register_scheduler(self, name: str, func: Scheduler) -> None:
        """
        Register a segment scheduler.

        Args:
            name (str): 名称。English: name.
            func (Scheduler): 可调用的策略或调度器。English: callable strategy or scheduler.
        """
        if not callable(func):
            raise TypeError("scheduler must be callable")
        self.schedulers[str(name)] = func

    def register_panel(self, panel: Panel) -> None:
        """
        Register a UI panel descriptor.

        Args:
            panel (Panel): UI 面板描述对象。English: UI panel descriptor.
        """
        self.panels.append(panel)

    def apply_to(self, config: DownloadConfig, *, strategy: str = "", scheduler: str = "") -> DownloadConfig:
        """
        Return a copy of ``config`` with a named strategy/scheduler attached.

        Args:
            config (DownloadConfig): 下载配置对象。English: download configuration object.
            strategy (str, optional): 策略名称；为空表示不启用。English: strategy name; empty disables it. 默认：``''``；default: ``''``.
            scheduler (str, optional): 分片调度器名称；为空表示不启用。English: segment scheduler name; empty disables it. 默认：``''``；default: ``''``.
        """
        changes: dict[str, Any] = {}
        if strategy:
            if strategy not in self.strategies:
                raise KeyError(f"unknown strategy: {strategy}")
            changes["reassign_func"] = self.strategies[strategy]
        if scheduler:
            if scheduler not in self.schedulers:
                raise KeyError(f"unknown scheduler: {scheduler}")
            changes["segment_scheduler"] = self.schedulers[scheduler]
        return config.copy(**changes) if changes else config

    def as_dict(self) -> dict[str, Any]:
        """Return a JSON-friendly summary for the Web API."""
        return {
            "loaded": list(self.loaded),
            "errors": list(self.errors),
            "strategies": sorted(self.strategies),
            "schedulers": sorted(self.schedulers),
            "panels": [panel.as_dict() for panel in self.panels],
        }


def default_plugin_dirs() -> list[Path]:
    """Return user plugin directories, honoring ``SEGPULL_PLUGINS``."""
    dirs: list[Path] = []
    extra = os.environ.get("SEGPULL_PLUGINS", "")
    for item in extra.split(os.pathsep):
        if item.strip():
            dirs.append(Path(item).expanduser())
    dirs.append(Path.home() / ".segpull" / "plugins")
    dirs.append(Path.cwd() / "segpull_plugins")
    seen: set[str] = set()
    unique: list[Path] = []
    for directory in dirs:
        key = str(directory.resolve()) if directory.exists() else str(directory)
        if key not in seen:
            seen.add(key)
            unique.append(directory)
    return unique


def _module_from_file(path: Path) -> ModuleType:
    """
    Load a plugin module from one source file.

    Args:
        path (Path): 插件源文件路径。English: plugin source path.
    """

    name = f"segpull_plugin_{path.stem}_{abs(hash(str(path))) & 0xFFFFFF:x}"
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load plugin: {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _register_module(registry: PluginRegistry, module: ModuleType, path: Path) -> None:
    """
    Register one loaded plugin module with a registry.

    Args:
        registry (PluginRegistry): 插件注册表。English: plugin registry.
        module (ModuleType): 已加载的插件模块。English: loaded plugin module.
        path (Path): 插件源文件路径。English: plugin source path.
    """

    if hasattr(module, "register"):
        module.register(registry)
    plugin = getattr(module, "PLUGIN", None)
    if isinstance(plugin, dict):
        strategy = plugin.get("strategy")
        if isinstance(strategy, tuple) and len(strategy) == 2:
            registry.register_strategy(str(strategy[0]), strategy[1])
        elif callable(strategy):
            registry.register_strategy(path.stem, strategy)
        scheduler = plugin.get("scheduler")
        if isinstance(scheduler, tuple) and len(scheduler) == 2:
            registry.register_scheduler(str(scheduler[0]), scheduler[1])
        elif callable(scheduler):
            registry.register_scheduler(path.stem, scheduler)
        for panel in plugin.get("panels", []):
            if isinstance(panel, Panel):
                registry.register_panel(panel)
            elif isinstance(panel, dict):
                registry.register_panel(
                    Panel(
                        id=str(panel.get("id", path.stem)),
                        title=str(panel.get("title", path.stem)),
                        fields=tuple(str(item) for item in panel.get("fields", [])),
                        description=str(panel.get("description", "")),
                        source=str(path),
                    )
                )


def load_plugins(paths: Iterable[str | Path] | None = None) -> PluginRegistry:
    """
    Load every ``*.py`` file from the given files/directories.

    Args:
        paths (Iterable[str | Path] | None, optional): 额外插件文件或目录列表。English: extra plugin files or directories. 默认：``None``；default: ``None``.
    """
    registry = PluginRegistry()
    roots = [Path(item) for item in paths] if paths is not None else default_plugin_dirs()
    for root in roots:
        files: list[Path] = []
        if root.is_dir():
            files = sorted(root.glob("*.py"))
        elif root.is_file() and root.suffix == ".py":
            files = [root]
        for path in files:
            try:
                module = _module_from_file(path)
                _register_module(registry, module, path)
                registry.loaded.append(str(path))
            except Exception as exc:  # noqa: BLE001 - one bad plugin must not kill the UI
                message = f"{path}: {exc}"
                registry.errors.append(message)
                logger.warning("Plugin load failed: %s", message)
    return registry
