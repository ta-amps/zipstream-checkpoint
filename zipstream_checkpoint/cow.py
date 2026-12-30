"""APFS clonefile() Copy-on-Write extraction and SHA-256 verified duplicate compaction."""

from __future__ import annotations

import ctypes
import hashlib
import os
import shutil
import stat
import sys
import uuid
import zipfile
from pathlib import Path
from typing import Dict, Iterable, Optional, Tuple

from .stream import CHUNK_SIZE, RangeFile, VirtualZip, calc_digest, read_chunks

DEFAULT_COW_MIN_BYTES = 4096
DEFAULT_COMPACT_MIN_BYTES = 90_000
DEFAULT_COMPACT_MAX_BYTES = 100_000_000
DEFAULT_COMPACT_EXTS = (".png", ".jpg", ".jpeg", ".webp", ".glb", ".zip", ".bin", ".mp4")


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fp:
        for block in iter(lambda: fp.read(CHUNK_SIZE), b""):
            h.update(block)
    return h.hexdigest()


def _darwin_libsystem():
    if sys.platform != "darwin":
        return None
    lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
    lib.clonefile.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint32]
    lib.clonefile.restype = ctypes.c_int
    lib.listxattr.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_size_t, ctypes.c_int]
    lib.listxattr.restype = ctypes.c_ssize_t
    return lib


def clonefile_verified(
    src: Path, dest: Path, expected_sha256: Optional[str] = None, allow_copy_fallback: bool = True
) -> Tuple[str, str]:
    """Clone src to dest as an independent writable inode on APFS, verifying SHA-256.

    Returns (method, sha256) where method is 'clonefile' on APFS or 'copy' on fallback.
    """
    src = Path(src)
    dest = Path(dest)
    if src.is_symlink() or not src.is_file():
        raise ValueError(f"Source must be a regular non-symlink file: {src}")
    dest.parent.mkdir(parents=True, exist_ok=True)
    method = "copy"
    lib = _darwin_libsystem()
    if lib is not None:
        rc = lib.clonefile(os.fsencode(src), os.fsencode(dest), 0)
        if rc == 0:
            method = "clonefile"
        elif not allow_copy_fallback:
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err), str(dest))
    if method == "copy":
        if not allow_copy_fallback:
            raise OSError("APFS clonefile unavailable on this platform")
        shutil.copyfile(src, dest)

    if os.path.samefile(dest, src):
        dest.unlink(missing_ok=True)
        raise RuntimeError("Cloned file unexpectedly shares source inode")
    digest = _file_sha256(dest)
    if expected_sha256 is not None and digest != expected_sha256:
        dest.unlink(missing_ok=True)
        raise ValueError(f"Cloned SHA-256 mismatch for {dest}")
    return method, digest


def extract_virtual_zip(
    vzip: VirtualZip,
    dest_dir: Path,
    source_root: Optional[Path] = None,
    floor_mib: int = 880,
    cow_min_bytes: int = DEFAULT_COW_MIN_BYTES,
) -> Dict[str, object]:
    """Extract a VirtualZip cleanly, using APFS clonefile CoW for SHA-verified local matches."""
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    root = Path(source_root).resolve() if source_root is not None else vzip.root
    cloned = 0
    extracted = 0
    with zipfile.ZipFile(RangeFile(vzip)) as zf:
        if zf.testzip() is not None:
            raise ValueError("Corrupt virtual ZIP member")
        for item in zf.infolist():
            if not item.filename.startswith(vzip.prefix) or ".." in item.filename:
                raise ValueError(f"Unsafe ZIP member path: {item.filename}")
            rel = item.filename[len(vzip.prefix) :]
            rec = vzip.index["files"][rel]
            target = dest_dir / item.filename
            done = False

            if sys.platform == "darwin" and item.file_size >= cow_min_bytes:
                candidate = root / rec.get("source", rel)
                if (
                    candidate.is_file()
                    and not candidate.is_symlink()
                    and candidate.resolve().is_relative_to(root)
                    and candidate.stat().st_size == item.file_size
                ):
                    try:
                        method, _ = clonefile_verified(
                            candidate, target, expected_sha256=rec["sha256"], allow_copy_fallback=False
                        )
                        if method == "clonefile":
                            cloned += 1
                            done = True
                    except (OSError, ValueError):
                        target.unlink(missing_ok=True)

            if not done:
                if shutil.disk_usage(dest_dir).free < item.file_size + floor_mib * (1 << 20):
                    raise OSError(f"Disk reserve reached extracting {item.filename}")
                zf.extract(item, dest_dir)
                extracted += 1
            if item.filename.endswith(".command"):
                target.chmod(0o755)
    return {"root": dest_dir / vzip.prefix, "cloned": cloned, "extracted": extracted}


def compact_duplicates(
    root: Path,
    extensions: Iterable[str] = DEFAULT_COMPACT_EXTS,
    min_bytes: int = DEFAULT_COMPACT_MIN_BYTES,
    max_bytes: int = DEFAULT_COMPACT_MAX_BYTES,
    protected_names: Iterable[str] = ("master.mp4", "section.h264", "source.png"),
) -> Dict[str, object]:
    """Deduplicate identical regular single-link files using verified APFS clonefile CoW."""
    root = Path(root).resolve()
    exts = {e.lower() for e in extensions}
    protected = set(protected_names)
    by_size: Dict[int, Dict[int, Path]] = {}

    for folder, dirs, names in os.walk(root):
        dirs[:] = [d for d in dirs if d not in ("node_modules", "private", ".git", "__pycache__") and not d.startswith(".")]
        for name in sorted(names):
            p = Path(folder) / name
            if name in protected or p.suffix.lower() not in exts:
                continue
            if p.is_symlink() or not p.is_file() or not p.resolve().is_relative_to(root):
                continue
            st = p.stat()
            if not (min_bytes <= st.st_size < max_bytes):
                continue
            by_size.setdefault(st.st_size, {})[st.st_ino] = p

    lib = _darwin_libsystem()
    saved_bytes = 0
    compacted = []

    for size, inode_map in sorted(by_size.items()):
        if len(inode_map) < 2:
            continue
        by_hash: Dict[str, list] = {}
        for p in inode_map.values():
            by_hash.setdefault(_file_sha256(p), []).append(p)
        for digest, files in by_hash.items():
            if len(files) < 2:
                continue
            files.sort(key=lambda x: (x.stat().st_nlink == 1, x.stat().st_mtime_ns, x.as_posix()))
            source = files[0]
            for dup in files[1:]:
                st1 = dup.lstat()
                if st1.st_nlink != 1 or st1.st_uid != os.getuid():
                    continue
                if lib is None:
                    continue
                if any(lib.listxattr(os.fsencode(x), None, 0, 0) > 0 for x in (dup, source)):
                    continue
                tmp = dup.with_name(f".{uuid.uuid4()}")
                try:
                    if lib.clonefile(os.fsencode(source), os.fsencode(tmp), 0) != 0:
                        continue
                    os.chmod(tmp, stat.S_IMODE(st1.st_mode))
                    os.utime(tmp, ns=(st1.st_atime_ns, st1.st_mtime_ns))
                    if _file_sha256(tmp) != digest or _file_sha256(dup) != digest or dup.lstat().st_ino != st1.st_ino:
                        continue
                    os.replace(tmp, dup)
                    saved_bytes += size
                    compacted.append(
                        {"path": dup.relative_to(root).as_posix(), "shared_with": source.relative_to(root).as_posix(), "bytes": size, "sha256": digest}
                    )
                finally:
                    tmp.unlink(missing_ok=True)

    return {"saved_bytes": saved_bytes, "compacted_count": len(compacted), "files": compacted}
