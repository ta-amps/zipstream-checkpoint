"""APFS clonefile() CoW separate-inode verification, virtual ZIP extraction, and duplicate compaction tests."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path

from zipstream_checkpoint import (
    VirtualZip,
    build_manifest,
    calc_digest,
    clonefile_verified,
    compact_duplicates,
    extract_virtual_zip,
)


class CowTests(unittest.TestCase):
    def test_clonefile_independent_inode_and_cow_isolation(self) -> None:
        with tempfile.TemporaryDirectory(prefix="zipstream-cow-") as td:
            root = Path(td)
            src = root / "source.bin"
            dst = root / "cloned.bin"
            payload = bytes([(i * 13) % 256 for i in range(65_536)])
            src.write_bytes(payload)
            expected = calc_digest([payload])[0]

            method, digest = clonefile_verified(src, dst, expected_sha256=expected)
            self.assertEqual(digest, expected)
            if sys.platform == "darwin":
                self.assertEqual(method, "clonefile")
            self.assertFalse(os.path.samefile(src, dst))

            # Writing to the clone must never mutate the source (Copy-on-Write isolation)
            dst.write_bytes(b"MUTATED" + payload[7:])
            self.assertEqual(src.read_bytes(), payload)

    def test_extract_virtual_zip_uses_apfs_cow_and_verifies_contents(self) -> None:
        with tempfile.TemporaryDirectory(prefix="zipstream-extract-") as td:
            root = Path(td)
            media = root / "frame.bin"
            media.write_bytes(bytes([(i * 29) % 256 for i in range(32_768)]))
            manifest = build_manifest(
                "cow-pack",
                "Cow Pack/",
                {"assets/frame.bin": media, "notes.txt": "small note\n"},
                root,
            )
            vzip = VirtualZip(manifest, root=root)
            out_dir = root / "extracted"
            out_dir.mkdir()
            res = extract_virtual_zip(vzip, out_dir, source_root=root, floor_mib=0)
            extracted_media = res["root"] / "assets/frame.bin"
            self.assertEqual(extracted_media.read_bytes(), media.read_bytes())
            self.assertFalse(os.path.samefile(extracted_media, media))
            if sys.platform == "darwin":
                self.assertEqual(res["cloned"], 1)

    def test_compact_duplicates_preserves_contents_and_skips_protected_or_hardlinked(self) -> None:
        with tempfile.TemporaryDirectory(prefix="zipstream-compact-") as td:
            root = Path(td)
            payload = bytes([(i * 31) % 256 for i in range(100_000)])
            a = root / "a.png"
            b = root / "b.png"
            protected = root / "source.png"
            linked = root / "c.png"
            linked_alias = root / "c_alias.png"
            for p in (a, b, protected, linked):
                p.write_bytes(payload)
            os.link(linked, linked_alias)

            protected_ino = protected.stat().st_ino
            linked_ino = linked.stat().st_ino
            res = compact_duplicates(root, min_bytes=90_000)
            if sys.platform == "darwin":
                # Hardlinked file is preferred as immutable CoW source; both single-link duplicates compact safely.
                self.assertEqual(res["compacted_count"], 2)
                self.assertEqual(res["saved_bytes"], 200_000)
                self.assertEqual({f["path"] for f in res["files"]}, {"a.png", "b.png"})
            self.assertEqual(a.read_bytes(), payload)
            self.assertEqual(b.read_bytes(), payload)
            self.assertFalse(os.path.samefile(a, b))
            self.assertEqual(protected.stat().st_ino, protected_ino)
            self.assertEqual(linked.stat().st_ino, linked_ino)
            self.assertEqual(linked.stat().st_nlink, 2)


if __name__ == "__main__":
    unittest.main()
