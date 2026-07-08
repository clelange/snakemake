"""File publication and path comparisons used by detached workflow sessions."""

import json
import os
import sqlite3
import tempfile
from bisect import bisect_left
from contextlib import closing
from pathlib import Path

if os.name == "nt":
    import ctypes
    from ctypes import wintypes

    _move_file = ctypes.WinDLL("kernel32", use_last_error=True).MoveFileExW
    _move_file.argtypes = [wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD]
    _move_file.restype = wintypes.BOOL
    MOVEFILE_REPLACE_EXISTING = 0x1
    MOVEFILE_WRITE_THROUGH = 0x8


def sync_directory(path: Path) -> None:
    if os.name == "nt":
        # Windows does not support opening a directory with os.open().
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish_json(path: Path, value, *, replace=True) -> None:
    f = tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False)
    temp = Path(f.name)
    try:
        with f:
            json.dump(value, f)
            f.flush()
            os.chmod(temp, 0o660)
            os.fsync(f.fileno())
        if os.name == "nt":
            flags = MOVEFILE_WRITE_THROUGH | (
                MOVEFILE_REPLACE_EXISTING if replace else 0
            )
            if not _move_file(str(temp), str(path), flags):
                raise ctypes.WinError(ctypes.get_last_error())
        elif replace:
            os.replace(temp, path)
        else:
            os.link(temp, path)
        sync_directory(path.parent)
    finally:
        temp.unlink(missing_ok=True)


def local_path_key(f) -> str:
    # Preserve the leaf entry a job may replace, including a symlink output.
    path = Path(f)
    if path.name == "..":
        return os.path.normcase(os.path.realpath(path))
    return os.path.normcase(
        os.path.normpath(os.path.join(os.path.realpath(path.parent), path.name))
    )


def input_symlink_targets(keys) -> dict[str, str]:
    """A reader owns both its directory entry and the file it dereferences."""
    return {
        key: os.path.normcase(os.path.realpath(key))
        for key in keys
        if os.path.isabs(key) and os.path.islink(key)
    }


def overlapping_paths(owned: set[str], requested) -> set[str]:
    """Local paths also conflict with their ancestors and descendants."""
    ordered = sorted(owned)
    conflicts = set()
    for key in requested:
        if key in owned:
            conflicts.add(key)
        elif os.path.isabs(key):
            if any(str(parent) in owned for parent in Path(key).parents):
                conflicts.add(key)
                continue
            prefix = os.path.join(key, "")
            index = bisect_left(ordered, prefix)
            if index < len(ordered) and ordered[index].startswith(prefix):
                conflicts.add(key)
    return conflicts


def legacy_sqlite_session_active(database: Path, namespace: str) -> bool:
    """Recognize a default SQLite session written before backend markers existed."""
    if not database.is_file():
        return False
    with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)) as conn:
        columns = {
            col[1] for col in conn.execute("PRAGMA table_info(snakemake_detached_runs)")
        }
        if not columns:
            return False
        manifest = "manifest" if "manifest" in columns else "NULL"
        row = conn.execute(
            f"SELECT state, {manifest} FROM snakemake_detached_runs WHERE namespace = ?",
            (namespace,),
        ).fetchone()
    if row is None or row[0].lower() == "failed":
        return False
    snapshot = json.loads(row[1]) if row[1] else None
    return not (snapshot and snapshot.get("completed"))
