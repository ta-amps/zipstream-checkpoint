"""Deliver self-contained virtual ZIP downloads without storing a second copy of media assets."""

from __future__ import annotations

import base64
import bisect
import hashlib
import http.server
import io
import json
import os
import re
import shutil
import socket
import stat
import struct
import tempfile
import zipfile
import zlib
from pathlib import Path
from typing import Dict, Iterable, Iterator, Mapping, Optional, Tuple, Union

CHUNK_SIZE = 512 * 1024  # 512 KiB streaming chunks (524,288 bytes)
INLINE_TEXT_LIMIT = 350_000
INLINE_TEXT_SUFFIXES = {".js", ".mjs", ".html", ".md", ".py", ".json", ".txt", ".command", ".m3u8"}


def require(ok: bool, msg: object) -> None:
    if not ok:
        raise ValueError(str(msg))


def safe_relpath(s: str) -> bool:
    p = Path(s)
    return (
        not p.is_absolute()
        and p.as_posix() == s
        and 0 < len(s) < 1024
        and "\\" not in s
        and not any(k.startswith(".") or k in ("node_modules", "private", "") for k in p.parts)
        and p.suffix.lower() not in (".dat", ".sqlite3", ".log", ".tmp")
    )


def calc_digest(blocks: Iterable[bytes]) -> Tuple[str, int, int]:
    h = hashlib.sha256()
    crc = 0
    size = 0
    for block in blocks:
        h.update(block)
        size += len(block)
        crc = zlib.crc32(block, crc) & 0xFFFFFFFF
    return h.hexdigest(), crc, size


def read_chunks(path: Path, chunk_size: int = CHUNK_SIZE) -> Iterator[bytes]:
    with Path(path).open("rb") as fp:
        yield from iter(lambda: fp.read(chunk_size), b"")


def atomic_write(path: Path, data: Union[str, bytes]) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with tmp.open("wb") as fp:
        fp.write(data if isinstance(data, bytes) else data.encode("utf-8"))
        fp.flush()
        os.fsync(fp.fileno())
    os.replace(tmp, path)


def build_manifest(
    name: str,
    prefix: str,
    entries: Mapping[str, Union[Path, str]],
    root: Path,
    inline_small_text: bool = True,
    output_path: Optional[Path] = None,
) -> dict:
    """Build a version-1 Stored-mode virtual ZIP manifest without duplicating media files."""
    root = Path(root).resolve()
    require(bool(name) and "/" not in name and "\\" not in name, f"Invalid archive name: {name}")
    require(prefix.endswith("/") and len(prefix) > 1, f"Prefix must end with '/': {prefix}")

    files: Dict[str, dict] = {}
    for rel_name, value in sorted(entries.items()):
        require(safe_relpath(rel_name), rel_name)
        if isinstance(value, Path):
            require(not value.is_symlink(), value)
            resolved = value.resolve()
            source = resolved.relative_to(root).as_posix()
            require(safe_relpath(source) and resolved.is_file(), source)
            sha, crc, size = calc_digest(read_chunks(resolved))
            ref: dict = {"source": source}
            if inline_small_text and size < INLINE_TEXT_LIMIT and resolved.suffix in INLINE_TEXT_SUFFIXES:
                raw = resolved.read_bytes()
                try:
                    text = raw.decode("utf-8")
                except UnicodeDecodeError:
                    pass
                else:
                    ref = {"text": text}
        else:
            require(isinstance(value, str), rel_name)
            encoded = value.encode("utf-8")
            sha, crc, size = calc_digest([encoded])
            ref = {"text": value}
        require(size < 0xFFFFFFFF, rel_name)
        files[rel_name] = dict(**ref, sha256=sha, size=size, crc=crc)

    manifest = {"version": 1, "name": name, "prefix": prefix, "files": files}
    vzip = VirtualZip(manifest, root=root)
    sha, _, total_bytes = calc_digest(vzip.blocks())
    manifest["sha256"] = sha
    manifest["bytes"] = total_bytes
    vzip.verify()

    if output_path is not None:
        atomic_write(output_path, json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
    return manifest


def index_existing_zip(
    name: str,
    prefix: str,
    archive_path: Path,
    source_map: Mapping[str, Path],
    root: Path,
    output_path: Optional[Path] = None,
) -> dict:
    """Create a version-2 header-preserving virtual layout for an existing Stored-media ZIP.

    Reconstructs the original archive byte-for-byte (100% SHA-256 identity) while referencing
    uncompressed media directly from disk instead of storing a duplicate archive copy.
    """
    root = Path(root).resolve()
    archive_path = Path(archive_path)
    require(
        archive_path.is_file() and not archive_path.is_symlink() and archive_path.stat().st_nlink == 1,
        "Expected a regular single-link source archive",
    )
    orig_sha, _, orig_bytes = calc_digest(read_chunks(archive_path))
    rows: Dict[str, dict] = {}
    layout = []

    with zipfile.ZipFile(archive_path) as zf, archive_path.open("rb") as src:
        require(zf.testzip() is None, "Corrupt source ZIP")
        members = zf.infolist()
        require(
            all(e.filename.startswith(prefix) and safe_relpath(e.filename[len(prefix) :]) for e in members),
            "Unexpected entry path in source ZIP",
        )

        def emit_inline(end_offset: int) -> None:
            gap = end_offset - src.tell()
            require(0 <= gap < 1_600_000, f"Unexpected inline header gap: {gap}")
            if gap:
                layout.append({"inline": base64.b64encode(src.read(gap)).decode("ascii")})

        for entry in members:
            rel_name = entry.filename[len(prefix) :]
            if entry.compress_type == zipfile.ZIP_STORED and rel_name in source_map:
                disk_path = Path(source_map[rel_name]).resolve()
                require(not Path(source_map[rel_name]).is_symlink() and disk_path.is_file(), disk_path)
                rel_src = disk_path.relative_to(root).as_posix()
                require(safe_relpath(rel_src), rel_src)
                sha, crc, size = calc_digest(read_chunks(disk_path))
                require((crc, size) == (entry.CRC, entry.file_size), f"Source mismatch for {rel_name}")
                with archive_path.open("rb") as hdr_fp:
                    hdr_fp.seek(entry.header_offset)
                    local_hdr = hdr_fp.read(30)
                    name_len, extra_len = struct.unpack_from("<HH", local_hdr, 26)
                    data_start = entry.header_offset + 30 + name_len + extra_len
                emit_inline(data_start)
                src.seek(size, os.SEEK_CUR)
                layout.append({"source": rel_name})
                rows[rel_name] = {"source": rel_src, "size": size, "crc": crc, "sha256": sha}
            else:
                raw = zf.read(entry)
                rows[rel_name] = {
                    "size": len(raw),
                    "crc": entry.CRC,
                    "sha256": hashlib.sha256(raw).hexdigest(),
                    "inline_entry": True,
                }
        emit_inline(orig_bytes)

    manifest = {
        "version": 2,
        "name": name,
        "prefix": prefix,
        "files": rows,
        "layout": layout,
        "bytes": orig_bytes,
        "sha256": orig_sha,
    }
    vzip = VirtualZip(manifest, root=root)
    vzip.verify()
    rebuilt_sha, _, rebuilt_bytes = calc_digest(vzip.blocks())
    require(rebuilt_sha == orig_sha and rebuilt_bytes == orig_bytes, "Reconstructed ZIP must match byte-for-byte")

    if output_path is not None:
        atomic_write(output_path, json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
    return manifest


class RangeFile(io.RawIOBase):
    """Seekable, read-only file-like adapter over a VirtualZip byte stream."""

    def __init__(self, vzip: "VirtualZip") -> None:
        self.reader = vzip
        self.at = 0

    def tell(self) -> int:
        return self.at

    def seekable(self) -> bool:
        return True

    def readable(self) -> bool:
        return True

    def seek(self, n: int, whence: int = 0) -> int:
        pos = n + (0, self.at, self.reader.size)[whence]
        if pos < 0:
            raise OSError("Before start of archive")
        self.at = pos
        return pos

    def read(self, n: int = -1) -> bytes:
        if self.at >= self.reader.size:
            return b""
        end = self.reader.size if n < 0 else min(self.reader.size, self.at + n)
        data = b"".join(self.reader.blocks(self.at, end))
        self.at += len(data)
        return data

    def readinto(self, b: bytearray) -> int:
        data = self.read(len(b))
        b[: len(data)] = data
        return len(data)


class VirtualZip:
    """Deterministic virtual ZIP stream backed by on-disk source extents and inline headers."""

    def __init__(self, index: Union[dict, Path], root: Optional[Path] = None) -> None:
        if isinstance(index, (str, Path)):
            index = json.loads(Path(index).read_text("utf-8"))
        self.root = Path(root).resolve() if root is not None else Path.cwd().resolve()
        self.index = index
        self.key = index["name"]
        self.name = self.key if self.key.endswith(".zip") else f"{self.key}.zip"
        self.prefix = index["prefix"]
        require(index.get("version") in (1, 2), f"Unsupported manifest version: {index.get('version')}")
        require(self.prefix.endswith("/"), "Manifest prefix must end with '/'")

        if index["version"] == 2:
            self.size = 0
            self.parts = []
            self.starts = []
            for item in index["layout"]:
                if "source" in item:
                    rel_name = item["source"]
                    require(safe_relpath(rel_name) and rel_name in index["files"], rel_name)
                    entry = index["files"][rel_name]
                    src_rel = entry["source"]
                    require(safe_relpath(src_rel), src_rel)
                    path = self.root / src_rel
                    n = entry["size"]
                    require(
                        path.is_file()
                        and not path.is_symlink()
                        and path.resolve().is_relative_to(self.root)
                        and path.stat().st_size == n,
                        f"Invalid source file {path}",
                    )
                    payload: Union[bytes, Path] = path
                else:
                    payload = base64.b64decode(item["inline"], validate=True)
                    n = len(payload)
                    require(0 < n < 1_600_000, "Invalid inline header block")
                self.starts.append(self.size)
                self.parts.append((self.size, payload, n))
                self.size += n
            require(self.size == index["bytes"], "Exact archive size mismatch")
            return

        # Version 1: synthesize deterministic Stored-mode ZIP headers & central directory on the fly.
        files = index["files"]
        offset = 0
        central = []
        extents = []
        for rel_name, row in files.items():
            require(safe_relpath(rel_name), rel_name)
            encoded_name = (self.prefix + rel_name).encode("utf-8")
            mode = 0o755 if rel_name.endswith(".command") else 0o644
            ext_attrs = (stat.S_IFREG | mode) << 16
            n = row["size"]
            crc = row["crc"]
            if "text" in row:
                payload = row["text"].encode("utf-8")
                require(len(payload) == n, "Inline data length mismatch")
            else:
                src_rel = row["source"]
                require(safe_relpath(src_rel), src_rel)
                path = self.root / src_rel
                require(
                    path.is_file()
                    and not path.is_symlink()
                    and path.resolve().is_relative_to(self.root)
                    and path.stat().st_size == n,
                    f"Missing or changed source file {src_rel}",
                )
                payload = path
            dos_date = ((2026 - 1980) << 9) | (12 << 5) | 29
            common = (20, 0x800, 0, 0, dos_date, crc, n, n, len(encoded_name), 0)
            local_hdr = struct.pack("<I5H3I2H", 0x04034B50, *common) + encoded_name
            central.append(
                struct.pack("<I6H3I5H2I", 0x02014B50, 0x0314, *common, 0, 0, 0, ext_attrs, offset)
                + encoded_name
            )
            extents.append((offset, local_hdr, len(local_hdr)))
            offset += len(local_hdr)
            if n:
                extents.append((offset, payload, n))
                offset += n

        cd_bytes = b"".join(central)
        require(len(files) < 65535 and offset + len(cd_bytes) + 22 < 2**32, "ZIP64 required")
        eocd = struct.pack("<I4H2IH", 0x06054B50, 0, 0, len(files), len(files), len(cd_bytes), offset, 0)
        tail = cd_bytes + eocd
        extents.append((offset, tail, len(tail)))
        self.parts = extents
        self.starts = [start for start, _, _ in extents]
        self.size = offset + len(tail)
        if "bytes" in index:
            require(index["bytes"] == self.size, f"Archive byte count mismatch for {self.key}")

    def duplicate_media_bytes(self) -> int:
        """Bytes of on-disk source media duplicated in the manifest (always 0)."""
        return 0

    def blocks(self, start: int = 0, stop: Optional[int] = None) -> Iterator[bytes]:
        if stop is None:
            stop = self.size
        require(0 <= start <= stop <= self.size, "Byte range out of bounds")
        idx = bisect.bisect_right(self.starts, start) - 1
        pos = start
        while pos < stop:
            part_start, payload, length = self.parts[idx]
            local_off = pos - part_start
            need = min(stop - pos, length - local_off)
            if isinstance(payload, bytes):
                yield payload[local_off : local_off + need]
            else:
                with payload.open("rb") as fp:
                    fp.seek(local_off)
                    remain = need
                    while remain:
                        chunk = fp.read(min(CHUNK_SIZE, remain))
                        require(bool(chunk), f"Unexpected EOF reading {payload}")
                        yield chunk
                        remain -= len(chunk)
            idx += 1
            pos += need

    def verify(self) -> None:
        with zipfile.ZipFile(RangeFile(self)) as zf:
            expected_names = {self.prefix + rel for rel in self.index["files"]}
            require(set(zf.namelist()) == expected_names, "Unexpected ZIP member list")
            for rel, rec in self.index["files"].items():
                with zf.open(self.prefix + rel) as member:
                    sha, crc, size = calc_digest(iter(lambda: member.read(262_144), b""))
                    require((sha, crc, size) == (rec["sha256"], rec["crc"], rec["size"]), f"Digest mismatch: {rel}")
            if "SHA256SUMS" in self.index["files"]:
                for line in zf.read(self.prefix + "SHA256SUMS").decode("utf-8").splitlines():
                    digest, target = line.split("  ", 1)
                    require(self.index["files"][target]["sha256"] == digest, f"SHA256SUMS mismatch: {target}")

    def materialize(self, dest_dir: Path, floor_gib: float = 2.5) -> Path:
        from .publish import publish_exclusive

        dest_dir = Path(dest_dir)
        dest = dest_dir / self.name
        if dest.exists():
            require(calc_digest(read_chunks(dest))[0] == self.index["sha256"], f"Keep existing file {dest}")
            return dest
        if shutil.disk_usage(dest_dir).free < int(floor_gib * (1 << 30)) + self.size:
            raise SystemExit(2)
        with tempfile.TemporaryDirectory(dir=dest_dir) as tmp_dir:
            temp = Path(tmp_dir) / self.name
            with temp.open("xb") as fp:
                for block in self.blocks():
                    fp.write(block)
                fp.flush()
                os.fsync(fp.fileno())
            require(calc_digest(read_chunks(temp))[0] == self.index["sha256"], self.key)
            with zipfile.ZipFile(temp) as zf:
                require(zf.testzip() is None, self.key)
            publish_exclusive(temp, dest)
        return dest


def parse_http_range(
    field: Optional[str], length: int, etag: str, if_range: Optional[str] = None
) -> Union[None, bool, Tuple[int, int]]:
    """Return (start, exclusive_end) for a single HTTP Range, None for full body, or False for 416."""
    if not field or (if_range is not None and if_range.strip() != etag):
        return None
    match = re.fullmatch(r"bytes=(\d{0,18})-(\d{0,18})", field.strip(), re.I | re.ASCII)
    if not match:
        return None
    start_s, stop_s = match.groups()
    if not start_s:
        if not stop_s:
            return None
        start = max(0, length - int(stop_s))
        stop = length
    else:
        start = int(start_s)
        stop = min(int(stop_s) + 1, length) if stop_s else length
    return (start, stop) if start < stop else False


class ArchiveHandler(http.server.BaseHTTPRequestHandler):
    """Minimal HTTP/1.1 handler serving VirtualZip archives with Range/If-Range and ETag."""

    def log_message(self, *args) -> None:
        return

    def do_HEAD(self) -> None:
        self.do_GET(head=True)

    def do_GET(self, head: bool = False) -> None:
        srv = self.server
        if self.headers.get("Host") != srv.host or not self.path.startswith(srv.prefix):
            self.send_error(404)
            return
        which = self.path[len(srv.prefix) :]
        vzip: Optional[VirtualZip] = srv.library.get(which)
        if vzip is None:
            self.send_error(404)
            return
        try:
            tag = '"' + vzip.index["sha256"] + '"'
            req = None if head else parse_http_range(self.headers.get("Range"), vzip.size, tag, self.headers.get("If-Range"))
            if req is False:
                self.send_response(416)
                self.send_header("Content-Range", f"bytes */{vzip.size}")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            lo, hi = req or (0, vzip.size)
            self.send_response(206 if req else 200)
            self.send_header("ETag", tag)
            self.send_header("Accept-Ranges", "bytes")
            if req:
                self.send_header("Content-Range", f"bytes {lo}-{hi - 1}/{vzip.size}")
            self.send_header("Content-Type", "application/zip")
            self.send_header("Content-Length", str(hi - lo))
            self.send_header("Content-Disposition", f'attachment; filename="{vzip.name}"')
            self.send_header("Cache-Control", "private, no-store")
            self.send_header("Cross-Origin-Resource-Policy", "same-origin")
            self.end_headers()
            if not head:
                for block in vzip.blocks(lo, hi):
                    self.wfile.write(block)
        except (ConnectionError, socket.timeout):
            pass
