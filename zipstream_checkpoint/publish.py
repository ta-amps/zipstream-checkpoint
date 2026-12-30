"""Prefix-verified resumable exports and exclusive linkless atomic publication."""

from __future__ import annotations

import ctypes
import errno
import fcntl
import hashlib
import os
import shutil
import stat
import sys
import zipfile
from pathlib import Path
from typing import Tuple

from .stream import CHUNK_SIZE, VirtualZip

FSYNC_INTERVAL_BYTES = 8 << 20  # 8 MiB periodic fsync + free-space re-check
RENAME_EXCL_DARWIN = 4
AT_FDCWD_LINUX = -100
RENAME_NOREPLACE_LINUX = 1


def publish_exclusive(source: Path, dest: Path) -> str:
    """Exclusive same-volume publish without overwriting dest, including linkless filesystems."""
    try:
        os.link(source, dest)
        return "link"
    except OSError as exc:
        if exc.errno not in (
            errno.EXDEV,
            errno.ENOTSUP,
            errno.EPERM,
            errno.EOPNOTSUPP,
            errno.ENOSYS,
            errno.EINVAL,
            errno.EMLINK,
        ):
            raise
    libc = ctypes.CDLL(None, use_errno=True)
    if sys.platform == "darwin":
        rc = libc.renamex_np(os.fsencode(source), os.fsencode(dest), RENAME_EXCL_DARWIN)
    elif sys.platform.startswith("linux") and hasattr(libc, "renameat2"):
        rc = libc.renameat2(
            AT_FDCWD_LINUX, os.fsencode(source), AT_FDCWD_LINUX, os.fsencode(dest), RENAME_NOREPLACE_LINUX
        )
    else:
        raise OSError(errno.ENOTSUP, "Volume does not support hard links or exclusive rename")
    if rc:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err), str(dest))
    return "move"


def _check(ok: bool, msg: str) -> None:
    if not ok:
        raise ValueError(msg)


def _identity(st: os.stat_result) -> Tuple[int, int, int, int]:
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns


def verified_file(path: Path, expected_size: int, expected_sha256: str) -> None:
    st = path.lstat()
    _check(stat.S_ISREG(st.st_mode) and st.st_size == expected_size, f"Keep existing file {path}")
    h = hashlib.sha256()
    with path.open("rb") as fp:
        for block in iter(lambda: fp.read(CHUNK_SIZE), b""):
            h.update(block)
    _check(
        h.hexdigest() == expected_sha256 and _identity(st) == _identity(path.lstat()),
        f"Contents differ. Keep {path}",
    )


def partial_path(vzip: VirtualZip, folder: Path) -> Path:
    return Path(folder) / f"{vzip.name}.{vzip.index['sha256'][:20]}.part"


def resume_export(vzip: VirtualZip, folder: Path, floor_gib: float = 2.5) -> Path:
    """Append to a .part export only after byte-verifying the full saved prefix."""
    folder = Path(folder)
    _check(folder.is_dir(), "Choose an existing destination folder")
    reserve_bytes = int(floor_gib * (1 << 30))
    final = folder / vzip.name
    stage = partial_path(vzip, folder)
    size = vzip.size
    digest = vzip.index["sha256"]

    if os.path.lexists(final):
        verified_file(final, size, digest)
        return final

    def ensure_room(needed: int) -> None:
        if shutil.disk_usage(folder).free < reserve_bytes + needed:
            raise SystemExit(2)

    existed = os.path.lexists(stage)
    if existed:
        st = stage.lstat()
        _check(
            stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_size <= size,
            f"Keep unrecognized partial file {stage}",
        )
    else:
        ensure_room(size)

    flags = os.O_RDWR | os.O_APPEND | os.O_NOFOLLOW | os.O_NONBLOCK
    if not existed:
        flags |= os.O_EXCL | os.O_CREAT

    with os.fdopen(os.open(stage, flags, 0o600), "r+b") as fp:
        fcntl.flock(fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
        st = os.fstat(fp.fileno())
        _check(
            st.st_nlink == 1
            and stat.S_ISREG(st.st_mode)
            and st.st_size <= size
            and _identity(stage.lstat()) == _identity(st),
            "Unexpected partial file state",
        )
        at = st.st_size
        if at:
            fp.seek(0)
            for piece in vzip.blocks(0, at):
                _check(fp.read(len(piece)) == piece, f"Saved prefix differs; keeping {stage}")
            _check(_identity(stage.lstat()) == _identity(st), "Partial file changed during prefix audit")

        ensure_room(size - at)
        fp.seek(0, os.SEEK_END)
        synced = at
        try:
            for piece in vzip.blocks(at, size):
                if at - synced >= FSYNC_INTERVAL_BYTES:
                    fp.flush()
                    os.fsync(fp.fileno())
                    synced = at
                    ensure_room(size - at)
                _check(fp.write(piece) == len(piece), "Incomplete write")
                at += len(piece)
        finally:
            fp.flush()
            os.fsync(fp.fileno())

        _check(at == size and _identity(stage.lstat()) == _identity(os.fstat(fp.fileno())), "File changed while writing")
        verified_file(stage, size, digest)
        fp.seek(0)
        with zipfile.ZipFile(fp) as zf:
            _check(zf.testzip() is None, f"Corrupt ZIP entry inside {stage}")
        _check(_identity(stage.lstat()) == _identity(os.fstat(fp.fileno())), "File moved during ZIP verification")
        if (
            publish_exclusive(stage, final) == "link"
            and os.path.samestat(final.lstat(), stage.lstat())
            and os.path.samestat(stage.lstat(), os.fstat(fp.fileno()))
        ):
            stage.unlink()
    return final
