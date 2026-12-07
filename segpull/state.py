"""Persistent resume state (a small JSON file next to the part files)."""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path
from typing import Any, Final

STATE_VERSION: int = 1
STATE_SUFFIX: str = ".segpull-state.json"
_lock: Final = threading.Lock()


def state_path(part_dir: Path, filename: str) -> Path:
    """
    Return the resume-state path for a target filename.

    Args:
        part_dir (Path): 分片文件目录。English: part-file directory.
        filename (str): 目标文件名。English: target filename.
    """
    return part_dir / f"{filename}{STATE_SUFFIX}"


def part_path(part_dir: Path, filename: str, index: int) -> Path:
    """
    Return the on-disk path for segment ``index``.

    Segment indexes are zero-based internally, but part files are numbered from
    one so a plan of N chunks produces ``name.part-1`` ... ``name.part-N``.

    Args:
        part_dir (Path): 分片文件目录。English: part-file directory.
        filename (str): 目标文件名。English: target filename.
        index (int): 从 0 开始的索引。English: zero-based index.
    """

    return part_dir / f"{filename}.part-{index + 1}"


def build_state(
    *,
    url: str,
    final_url: str,
    filename: str,
    dest: Path,
    total_size: int | None,
    etag: str | None,
    last_modified: str | None,
    chunk_size: int,
    segments: list[dict[str, Any]],
    expected_hash: str | None,
    hash_type: str,
) -> dict[str, Any]:
    """
    Assemble the JSON-ready resume state for a download plan.

    Args:
        url (str): 下载地址。English: download URL.
        final_url (str): 重定向后的最终 URL。English: final URL after redirects.
        filename (str): 目标文件名。English: target filename.
        dest (Path): 目标文件或目录；为空时使用默认目录。English: destination file or directory; defaults to the configured directory.
        total_size (int | None): 文件总大小（字节）。English: total file size in bytes.
        etag (str | None): HTTP ETag 值。English: HTTP ETag value.
        last_modified (str | None): HTTP Last-Modified 值。English: HTTP Last-Modified value.
        chunk_size (int): 每个分片的目标大小（字节）。English: target size of each segment in bytes.
        segments (list[dict[str, Any]]): 分片状态字典列表。English: list of segment state mappings.
        expected_hash (str | None): 期望的校验值；为空时不校验。English: expected checksum; empty disables verification.
        hash_type (str): 哈希算法名称。English: hash algorithm name.
    """
    return {
        "version": STATE_VERSION,
        "url": url,
        "final_url": final_url,
        "filename": filename,
        "dest": str(dest),
        "total_size": total_size,
        "etag": etag,
        "last_modified": last_modified,
        "chunk_size": chunk_size,
        "segments": segments,
        "expected_hash": expected_hash,
        "hash_type": hash_type,
        "updated_at": time.time(),
        "pid": os.getpid(),
    }


def save_state(path: Path, state: dict[str, Any]) -> None:
    """
    Atomically write the state file.

    Args:
        path (Path): 断点状态文件路径。English: resume state file path.
        state (dict[str, Any]): 断点续传状态字典。English: resume state mapping.
    """

    path.parent.mkdir(parents=True, exist_ok=True)
    payload = dict(state)
    payload["version"] = STATE_VERSION
    payload["updated_at"] = time.time()
    tmp = path.with_name(f"{path.name}.tmp-{os.getpid()}-{threading.get_ident()}")
    with _lock:
        with tmp.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=1)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)


def load_state(path: Path) -> dict[str, Any] | None:
    """
    Load a state file, returning ``None`` if missing, corrupt or stale.

    Args:
        path (Path): 断点状态文件路径。English: resume state file path.
    """
    if not path.is_file():
        return None
    try:
        with path.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict) or data.get("version") != STATE_VERSION:
        return None
    return data


def remove_state(path: Path) -> None:
    """
    Delete a state file, ignoring missing-file and OS errors.

    Args:
        path (Path): 断点状态文件路径。English: resume state file path.
    """
    try:
        path.unlink()
    except FileNotFoundError:
        pass
    except OSError:
        pass


def same_dest(a: str | Path, b: str | Path) -> bool:
    """
    Return whether two paths normalise to the same destination.

    Args:
        a (str | Path): 第一个路径。English: first path.
        b (str | Path): 第二个路径。English: second path.
    """
    return os.path.normcase(os.path.abspath(os.fspath(a))) == os.path.normcase(
        os.path.abspath(os.fspath(b))
    )
