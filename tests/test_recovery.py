"""Destructive fault-injection tests for WAL journal, crash rollback, flock guards, and reconciliation."""

from __future__ import annotations

import fcntl
import hashlib
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from zipstream_checkpoint import JobLedger, inspect_checkpoint, reconcile_pipeline


class RecoveryFaultInjectionTests(unittest.TestCase):
    def test_fault_injection_and_reconciliation(self) -> None:
        with tempfile.TemporaryDirectory(prefix="zipstream-recovery-") as td:
            root = Path(td)
            chunks_dir = root / "work/chunks"
            chunks_dir.mkdir(parents=True)
            locks = [root / "work" / f"{tag}.lock" for tag in ("recovery", "render-a", "package")]
            db_path = root / "queue.sqlite3"
            ck_path = root / "work/checkpoint.sqlite3"
            final_out = root / "video/output.mp4"
            final_out.parent.mkdir(parents=True)
            final_rec = root / "work/mux.json"

            ledger = JobLedger(db_path, status_dir=root / "work")
            job_rows = [(f"01/frames/{i:02d}", 1, "frames", i) for i in range(1, 21)] + [
                ("01/mix/00", 1, "mix", 0),
                ("01/package/00", 1, "package", 0),
            ]
            # 1. Idempotent initialization
            for _ in range(3):
                self.assertEqual(ledger.init_jobs(job_rows), 22)

            ledger.change("01/mix/00", "done")
            ledger.change("01/frames/01", "running")
            ledger.change("01/frames/02", "done")
            ledger.change("01/frames/03", "running")
            ledger.change("01/frames/04", "done")
            ledger.change("01/package/00", "running")

            # 2. Abrupt process death (os._exit(23)) rolls back uncommitted WAL write
            crash = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    (
                        "import sqlite3, os; "
                        f"d = sqlite3.connect({str(db_path)!r}); "
                        "d.execute('BEGIN IMMEDIATE'); "
                        "d.execute(\"UPDATE jobs SET state='done'\"); "
                        "os._exit(23)"
                    ),
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(crash.returncode, 23)
            done_count = ledger.query("SELECT COUNT(*) AS c FROM jobs WHERE state='done'")[0]["c"]
            self.assertEqual(done_count, 3)

            # Prepare chunk artifacts: 1 valid, 2 same-size tampered, 3 .part only, 4 stale sig, 5 bad JSON, 6 null JSON
            def make_chunk(idx: int) -> Path:
                p = chunks_dir / f"{idx:02d}.h264"
                data = bytes([idx]) * 16_384
                p.write_bytes(data)
                p.with_suffix(".json").write_text(
                    json.dumps(
                        {
                            "sig": "build-v1",
                            "frames": 720,
                            "fps": 24,
                            "first": (idx - 1) * 30,
                            "size": len(data),
                            "sha256": hashlib.sha256(data).hexdigest(),
                        }
                    )
                )
                return p

            valid = make_chunk(1)
            broken = make_chunk(2)
            broken.write_bytes(b"X" * 16_384)
            (chunks_dir / "03.part").write_bytes(b"uncommitted")
            stale_rec = make_chunk(4).with_suffix(".json")
            rec4 = json.loads(stale_rec.read_text())
            rec4["sig"] = "old-build"
            stale_rec.write_text(json.dumps(rec4))
            make_chunk(5).with_suffix(".json").write_bytes(b"{")
            make_chunk(6).with_suffix(".json").write_text("null")

            chunk_jobs = [
                (f"01/frames/{i:02d}", chunks_dir / f"{i:02d}.h264", {"frames": 720, "fps": 24, "first": (i - 1) * 30})
                for i in range(1, 21)
            ]

            # 3. Active worker flock blocks reconciliation
            with (root / "work/render-a.lock").open("a") as lock_fp:
                fcntl.flock(lock_fp.fileno(), fcntl.LOCK_EX)
                with self.assertRaisesRegex(RuntimeError, "Active worker"):
                    reconcile_pipeline(
                        ledger, ck_path, locks, chunk_jobs, "build-v1", "01/package/00", final_out, final_rec, 8192
                    )

            # 4. Reconcile salvages chunk 1 and rejects 2/3/4/5/6 + resets running package
            res = reconcile_pipeline(
                ledger, ck_path, locks, chunk_jobs, "build-v1", "01/package/00", final_out, final_rec, 8192
            )
            self.assertEqual(res["backup_jobs"], 22)
            self.assertEqual(ledger.state("01/frames/01"), "done")
            for idx in (2, 3, 4, 5, 6):
                self.assertEqual(ledger.state(f"01/frames/{idx:02d}"), "waiting")
            self.assertEqual(ledger.state("01/package/00"), "waiting")
            self.assertEqual(valid.stat().st_size, 16_384)
            self.assertEqual(broken.stat().st_size, 16_384)

            # 5. Checkpoint passes integrity_check; repeated reconcile is idempotent (0 new events)
            self.assertEqual(inspect_checkpoint(ck_path)[0], 22)
            event_count = ledger.query("SELECT COUNT(*) AS c FROM events")[0]["c"]
            res2 = reconcile_pipeline(
                ledger, ck_path, locks, chunk_jobs, "build-v1", "01/package/00", final_out, final_rec, 8192
            )
            self.assertEqual(res2["updates"], 0)
            self.assertEqual(ledger.query("SELECT COUNT(*) AS c FROM events")[0]["c"], event_count)

            # 6. Protects unrecognized final output without overwriting
            final_out.write_bytes(b"Unrecognized content")
            with self.assertRaisesRegex(RuntimeError, "unrecognized output"):
                reconcile_pipeline(
                    ledger, ck_path, locks, chunk_jobs, "build-v1", "01/package/00", final_out, final_rec, 8192
                )
            self.assertEqual(final_out.read_bytes(), b"Unrecognized content")

            # 7. Verified final output marks package done; removing it reopens only unverified chunks
            final_rec.write_text(json.dumps({"hash": hashlib.sha256(final_out.read_bytes()).hexdigest()}))
            for idx in range(1, 21):
                ledger.change(f"01/frames/{idx:02d}", "done")
            reconcile_pipeline(
                ledger, ck_path, locks, chunk_jobs, "build-v1", "01/package/00", final_out, final_rec, 8192
            )
            self.assertEqual(ledger.state("01/package/00"), "done")

            final_out.unlink()
            reconcile_pipeline(
                ledger, ck_path, locks, chunk_jobs, "build-v1", "01/package/00", final_out, final_rec, 8192
            )
            waiting_frames = ledger.query("SELECT COUNT(*) AS c FROM jobs WHERE stage='frames' AND state='waiting'")[0][
                "c"
            ]
            self.assertEqual(waiting_frames, 19)
            self.assertEqual(ledger.state("01/package/00"), "waiting")


if __name__ == "__main__":
    unittest.main()
