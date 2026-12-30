"""Command-line entrypoint for zipstream-checkpoint."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path

from .checkpoint import JobLedger, backup_checkpoint, inspect_checkpoint, verify_and_restore
from .cow import compact_duplicates, extract_virtual_zip
from .publish import resume_export
from .stream import VirtualZip, build_manifest, calc_digest


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="zipstream-checkpoint",
        description="Zero-duplication virtual ZIP streaming, atomic publish, APFS clonefile CoW, and SQLite WAL checkpoints.",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_verify = sub.add_parser("verify", help="Verify a virtual ZIP manifest and full SHA-256 digest.")
    p_verify.add_argument("manifest", type=Path)
    p_verify.add_argument("--root", type=Path, default=Path("."))

    p_export = sub.add_parser("export", help="Resumable prefix-verified export of a virtual ZIP manifest.")
    p_export.add_argument("manifest", type=Path)
    p_export.add_argument("--root", type=Path, default=Path("."))
    p_export.add_argument("--dest", type=Path, required=True)
    p_export.add_argument("--floor", type=float, default=2.5, help="Free space floor in GiB (default: 2.5)")

    p_ck = sub.add_parser("checkpoint", help="Create or check a SQLite WAL checkpoint.")
    p_ck.add_argument("--db", type=Path, required=True)
    p_ck.add_argument("--out", type=Path, required=True)
    p_ck.add_argument("--restore", action="store_true", help="Atomically install --out onto --db")

    p_demo = sub.add_parser("demo", help="Run a self-contained temp-dir demonstration of virtual ZIP streaming and WAL restore.")

    args = parser.parse_args(argv)
    if args.cmd == "verify":
        vzip = VirtualZip(args.manifest, root=args.root)
        vzip.verify()
        sha, _, total = calc_digest(vzip.blocks())
        if sha != vzip.index["sha256"]:
            raise SystemExit("Archive SHA-256 mismatch")
        print(json.dumps({"name": vzip.name, "bytes": total, "sha256": sha, "duplicate_media_bytes": 0}))
        return 0
    if args.cmd == "export":
        vzip = VirtualZip(args.manifest, root=args.root)
        out = resume_export(vzip, args.dest, floor_gib=args.floor)
        print(str(out))
        return 0
    if args.cmd == "checkpoint":
        locks = [args.db.parent / "worker.lock"]
        if args.restore:
            res = verify_and_restore(args.db, args.out, locks, install=True)
            print(json.dumps({**res, "archived_to": str(res["archived_to"])}))
        else:
            ledger = JobLedger(args.db)
            jobs_count, seq = backup_checkpoint(ledger, args.out)
            print(json.dumps({"checkpoint": str(args.out), "jobs": jobs_count, "event_seq": seq}))
        return 0
    if args.cmd == "demo":
        with tempfile.TemporaryDirectory(prefix="zipstream-demo-") as td:
            root = Path(td)
            media = root / "media.bin"
            media.write_bytes(b"Z" * 16_384)
            manifest = build_manifest("demo-pack", "Demo Pack/", {"assets/media.bin": media, "README.txt": "hello\n"}, root)
            vzip = VirtualZip(manifest, root=root)
            dest = root / "out"
            dest.mkdir()
            written = resume_export(vzip, dest, floor_gib=0)
            extracted = extract_virtual_zip(vzip, root / "extract", source_root=root, floor_mib=0)
            db = root / "queue.sqlite3"
            ck = root / "checkpoint.sqlite3"
            ledger = JobLedger(db, status_dir=root / "work")
            count = ledger.init_jobs([("01/chunk/01", 1, "chunk", 1), ("01/package/00", 1, "package", 0)])
            ledger.change("01/chunk/01", "done", "verified")
            jobs_n, seq = backup_checkpoint(ledger, ck)
            inspect_checkpoint(ck)
            print(
                json.dumps(
                    {
                        "archive_bytes": written.stat().st_size,
                        "duplicate_media_bytes": vzip.duplicate_media_bytes(),
                        "sha256": manifest["sha256"],
                        "cow_cloned_files": extracted["cloned"],
                        "wal_checkpoint_jobs": jobs_n,
                        "wal_event_seq": seq,
                    },
                    indent=2,
                )
            )
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
