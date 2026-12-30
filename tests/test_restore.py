"""Validate lock-guarded SQLite checkpoint inspection, atomic restore, WAL archiving, and corrupt-copy rejection."""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from zipstream_checkpoint import (
    JobLedger,
    backup_checkpoint,
    guarded_locks,
    inspect_checkpoint,
    verify_and_restore,
)


class RestoreTests(unittest.TestCase):
    def test_locks_validation_restore_archive_and_corrupt_rejection(self) -> None:
        with tempfile.TemporaryDirectory(prefix="zipstream-restore-") as td:
            home = Path(td)
            db_path = home / "queue.sqlite3"
            ck_path = home / "work/checkpoint.sqlite3"
            locks = [home / "work/recovery.lock", home / "work/worker.lock"]

            ledger = JobLedger(db_path, status_dir=home / "work")
            expected_ids = {f"01/step/{i:02d}" for i in range(1, 9)}
            ledger.init_jobs([(jid, 1, "step", i) for i, jid in enumerate(sorted(expected_ids), 1)])
            ledger.change("01/step/01", "done", "verified")
            jobs_n, seq = backup_checkpoint(ledger, ck_path, expected_jobs=expected_ids)
            self.assertEqual(jobs_n, 8)
            self.assertEqual(seq, 1)

            # Corrupt live DB + WAL/SHM files
            damaged = b"Damaged database for testing."
            db_path.write_bytes(damaged)
            for suffix in ("-wal", "-shm"):
                Path(str(db_path) + suffix).write_bytes(damaged)

            # Active lock blocks restore
            with guarded_locks(locks):
                with self.assertRaisesRegex(RuntimeError, "Active worker"):
                    verify_and_restore(db_path, ck_path, locks, expected_jobs=expected_ids, install=True)
            self.assertEqual(db_path.read_bytes(), damaged)

            # Check-only mode validates checkpoint without modifying live DB
            chk = verify_and_restore(db_path, ck_path, locks, expected_jobs=expected_ids, install=False)
            self.assertEqual(chk["verified_jobs"], 8)
            self.assertFalse(chk["installed"])
            self.assertEqual(db_path.read_bytes(), damaged)

            # Atomic install archives damaged DB + -wal + -shm and installs valid checkpoint
            restored = verify_and_restore(db_path, ck_path, locks, expected_jobs=expected_ids, install=True)
            self.assertTrue(restored["installed"])
            self.assertEqual(db_path.read_bytes(), ck_path.read_bytes())
            archive_dir = restored["archived_to"]
            for suffix in ("", "-wal", "-shm"):
                self.assertEqual((archive_dir / (db_path.name + suffix)).read_bytes(), damaged)
                if suffix:
                    self.assertFalse(Path(str(db_path) + suffix).exists())

            # Corrupt checkpoint is refused while preserving the restored DB
            ck_path.write_bytes(b"bad checkpoint")
            with self.assertRaises((ValueError, sqlite3.Error)):
                verify_and_restore(db_path, ck_path, locks, expected_jobs=expected_ids, install=True)
            self.assertEqual(inspect_checkpoint(db_path, expected_jobs=expected_ids)[0], 8)


if __name__ == "__main__":
    unittest.main()
