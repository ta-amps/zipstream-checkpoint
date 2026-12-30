"""Recovery, HTTP Range, version-2 zero-copy reconstruction, and linkless atomic publish tests."""

from __future__ import annotations

import errno
import http.server
import os
import tempfile
import threading
import unittest
import urllib.request
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from zipstream_checkpoint import (
    ArchiveHandler,
    VirtualZip,
    build_manifest,
    calc_digest,
    index_existing_zip,
    parse_http_range,
    partial_path,
    publish_exclusive,
    resume_export,
)


def make_sample_vzip(root: Path) -> VirtualZip:
    entries = {}
    for n in range(3):
        text = f"track{n}\n" + (f"abcdef{n}" * 5100)
        entries[f"notes/{n}.txt"] = text
    media = root / "audio_sample.bin"
    media.write_bytes(bytes([n % 251 for n in range(65_536)]))
    entries["media/audio_sample.bin"] = media
    manifest = build_manifest("sample-kit", "Sample Kit/", entries, root)
    return VirtualZip(manifest, root=root)


class KitOutputChecks(unittest.TestCase):
    def setUp(self) -> None:
        self.td = tempfile.TemporaryDirectory(prefix="zipstream-kit-")
        self.addCleanup(self.td.cleanup)
        self.root = Path(self.td.name)
        self.base = self.root / "out"
        self.base.mkdir()
        self.vzip = make_sample_vzip(self.root)
        self.target = self.base / self.vzip.name
        self.part = partial_path(self.vzip, self.base)
        self.raw_bytes = b"".join(self.vzip.blocks())

    def test_slices(self) -> None:
        for a, b in [
            (0, 1),
            (0, 0),
            (self.vzip.size, self.vzip.size),
            (19, 49_134),
            (50_000, self.vzip.size),
        ]:
            self.assertEqual(self.raw_bytes[a:b], b"".join(self.vzip.blocks(a, b)))
        self.assertEqual(self.vzip.duplicate_media_bytes(), 0)

    def test_http_range_parser(self) -> None:
        cases = [
            ("bytes=3-7", (3, 8)),
            ("bytes=-5", (15, 20)),
            ("BYTES=5-", (5, 20)),
            ("bytes=-200", (0, 20)),
            ("bytes=2-100", (2, 20)),
            ("bytes=20-", False),
            ("bytes=18-4", False),
            ("bytes=-0", False),
            ("bytes=0-3,6-9", None),
            ("foo", None),
            ("bytes=-", None),
            ("bytes=4-3", False),
        ]
        for header, expected in cases:
            self.assertEqual(parse_http_range(header, 20, '"ok"'), expected)
        self.assertIsNone(parse_http_range("bytes=3-", 20, '"ok"', '"old"'))
        self.assertEqual(parse_http_range("bytes=3-", 20, '"ok"', '"ok"'), (3, 20))

    def test_http_range_server(self) -> None:
        with http.server.ThreadingHTTPServer(("127.0.0.1", 0), ArchiveHandler) as srv:
            srv.library = {self.vzip.name: self.vzip}
            srv.prefix = "/dl/"
            srv.host = f"127.0.0.1:{srv.server_port}"
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            try:
                url = f"http://{srv.host}/dl/{self.vzip.name}"
                req = urllib.request.Request(url, headers={"Range": "bytes=100-511"})
                with urllib.request.urlopen(req, timeout=5) as resp:
                    self.assertEqual(resp.status, 206)
                    self.assertEqual(resp.read(), self.raw_bytes[100:512])
                    self.assertEqual(resp.headers["Accept-Ranges"], "bytes")
            finally:
                srv.shutdown()
                t.join()

    def test_version2_exact_zip_reconstruction(self) -> None:
        # Build a real ZIP with Stored media + Deflated text, index it without storing media bytes,
        # and assert 100% SHA-256 byte-for-byte reconstruction.
        media_dir = self.root / "store"
        media_dir.mkdir()
        img_path = media_dir / "frame01.jpg"
        audio_path = media_dir / "clip01.mp3"
        img_path.write_bytes(b"\xff\xd8\xff" + bytes([i % 256 for i in range(40_960)]))
        audio_path.write_bytes(b"ID3" + bytes([(i * 7) % 256 for i in range(81_920)]))
        orig_zip = self.root / "original-media.zip"
        prefix = "Release Media/"
        with zipfile.ZipFile(orig_zip, "w") as zf:
            zf.write(img_path, prefix + "frame01.jpg", compress_type=zipfile.ZIP_STORED)
            zf.write(audio_path, prefix + "clip01.mp3", compress_type=zipfile.ZIP_STORED)
            zf.writestr(prefix + "playlist.m3u8", "#EXTM3U\nclip01.mp3\n", compress_type=zipfile.ZIP_DEFLATED)

        orig_bytes = orig_zip.read_bytes()
        orig_sha = calc_digest([orig_bytes])[0]
        manifest = index_existing_zip(
            "original-media",
            prefix,
            orig_zip,
            {"frame01.jpg": img_path, "clip01.mp3": audio_path},
            self.root,
        )
        orig_zip.unlink()  # Delete the physical ZIP — reconstruct purely from manifest + disk media
        v2 = VirtualZip(manifest, root=self.root)
        rebuilt = b"".join(v2.blocks())
        self.assertEqual(len(rebuilt), len(orig_bytes))
        self.assertEqual(calc_digest([rebuilt])[0], orig_sha)
        self.assertEqual(rebuilt, orig_bytes)
        v2.verify()

    def test_resume_after_interrupt(self) -> None:
        def interrupt(a, b):
            yield self.raw_bytes[0:43_332]
            raise KeyboardInterrupt()

        with patch.object(self.vzip, "blocks", interrupt), self.assertRaises(KeyboardInterrupt):
            resume_export(self.vzip, self.base, 0)
        self.assertEqual(self.part.read_bytes(), self.raw_bytes[:43_332])
        self.assertFalse(self.target.exists())

        self.assertEqual(resume_export(self.vzip, self.base, 0), self.target)
        self.assertEqual(self.target.read_bytes(), self.raw_bytes)
        self.assertFalse(self.part.exists())
        inode = self.target.stat().st_ino
        self.assertEqual(resume_export(self.vzip, self.base, 0).stat().st_ino, inode)
        with zipfile.ZipFile(self.target) as zf:
            self.assertIsNone(zf.testzip())

    def test_all_ready_part(self) -> None:
        self.part.write_bytes(self.raw_bytes)
        self.assertEqual(resume_export(self.vzip, self.base, 0).read_bytes(), self.raw_bytes)

    def test_reject_modified_prefix(self) -> None:
        frag = self.raw_bytes[:455] + b"X"
        self.part.write_bytes(frag)
        with self.assertRaises(ValueError):
            resume_export(self.vzip, self.base, 0)
        self.assertEqual(self.part.read_bytes(), frag)
        self.assertFalse(self.target.exists())

    def test_reject_existing_mismatched_target(self) -> None:
        self.target.write_bytes(b"x" * self.vzip.size)
        with self.assertRaises(ValueError):
            resume_export(self.vzip, self.base, 0)
        self.assertEqual(self.target.read_bytes(), b"x" * self.vzip.size)

    def test_reject_symlink_part(self) -> None:
        other = self.base / "example"
        other.write_bytes(self.raw_bytes[:100])
        self.part.symlink_to(other)
        with self.assertRaises(ValueError):
            resume_export(self.vzip, self.base, 0)
        self.assertEqual(other.read_bytes(), self.raw_bytes[:100])

    def test_reject_hardlink_part(self) -> None:
        other = self.base / "notes"
        other.write_bytes(self.raw_bytes[:36])
        os.link(other, self.part)
        with self.assertRaises(ValueError):
            resume_export(self.vzip, self.base, 0)
        self.assertEqual(other.read_bytes(), self.raw_bytes[:36])

    def test_disk_reserve_guard(self) -> None:
        self.part.write_bytes(self.raw_bytes[:100])
        with patch("shutil.disk_usage", return_value=SimpleNamespace(free=120)), self.assertRaises(SystemExit) as cm:
            resume_export(self.vzip, self.base, 0)
        self.assertEqual(cm.exception.code, 2)
        self.assertEqual(self.part.read_bytes(), self.raw_bytes[:100])

    def test_linkless_atomic_publish(self) -> None:
        with patch("os.link", side_effect=OSError(errno.ENOTSUP, "No hard links")):
            self.assertEqual(resume_export(self.vzip, self.base, 0).read_bytes(), self.raw_bytes)
        self.assertFalse(self.part.exists())

    def test_linkless_no_replacement(self) -> None:
        self.target.write_bytes(b"keep")
        self.part.write_bytes(b"new")
        with patch("os.link", side_effect=OSError(errno.ENOTSUP, "No hard links")), self.assertRaises(FileExistsError):
            publish_exclusive(self.part, self.target)
        self.assertEqual(self.target.read_bytes(), b"keep")
        self.assertEqual(self.part.read_bytes(), b"new")

    def test_false_digest(self) -> None:
        self.vzip.index["sha256"] = "0" * 64
        with self.assertRaises(ValueError):
            resume_export(self.vzip, self.base, 0)
        self.assertFalse(self.target.exists())


if __name__ == "__main__":
    unittest.main()
