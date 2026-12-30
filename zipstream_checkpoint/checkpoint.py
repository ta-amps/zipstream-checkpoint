"""flock-guarded SQLite WAL job journal, consistent db.backup() checkpoints, reconciliation, and atomic restore."""

from __future__ import annotations

import contextlib
import datetime
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import time
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

from .stream import atomic_write


def utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as fp:
        for block in iter(lambda: fp.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


@contextlib.contextmanager
def guarded_locks(lock_paths: Sequence[Path]):
    """Acquire non-blocking exclusive advisory flock on every lockfile; fail fast if any worker is active."""
    with contextlib.ExitStack() as stack:
        for lock_path in lock_paths:
            lock_path = Path(lock_path)
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            handle = stack.enter_context(lock_path.open("a"))
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RuntimeError(f"Active worker holds {lock_path.name}") from exc
        yield


class JobLedger:
    """Finite SQLite WAL job journal with explicit state transitions and immutable event log."""

    VALID_STATES = ("waiting", "running", "failed", "done", "hold")

    def __init__(self, db_path: Path, status_dir: Optional[Path] = None) -> None:
        self.db_path = Path(db_path)
        self.status_dir = Path(status_dir) if status_dir is not None else self.db_path.parent / "work"

    def connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(str(self.db_path), timeout=30, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout=30000")
        db.execute("PRAGMA synchronous=FULL")
        return db

    def init_jobs(self, job_rows: Sequence[Tuple[str, int, str, int]]) -> int:
        """Idempotently initialize schema in WAL mode and insert expected jobs."""
        with contextlib.closing(self.connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS jobs(
                    id TEXT PRIMARY KEY,
                    unit INTEGER,
                    stage TEXT,
                    number INTEGER,
                    state TEXT DEFAULT 'waiting',
                    attempts INTEGER DEFAULT 0,
                    detail TEXT DEFAULT '',
                    updated TEXT
                );
                CREATE TABLE IF NOT EXISTS events(
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT,
                    job TEXT,
                    state TEXT,
                    detail TEXT
                );
                """
            )
            ts = utc_now()
            db.execute("BEGIN IMMEDIATE")
            for job_id, unit, stage, num in job_rows:
                db.execute(
                    "INSERT OR IGNORE INTO jobs(id, unit, stage, number, updated) VALUES(?, ?, ?, ?, ?)",
                    (job_id, unit, stage, num, ts),
                )
            db.commit()
            return db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]

    def query(self, sql: str, args: Sequence = ()) -> List[dict]:
        with contextlib.closing(self.connect()) as db:
            return [dict(row) for row in db.execute(sql, args)]

    def state(self, job_id: str) -> str:
        rows = self.query("SELECT state FROM jobs WHERE id = ?", (job_id,))
        if not rows:
            raise KeyError(job_id)
        return rows[0]["state"]

    def change(
        self, job_id: str, new_state: str, detail: str = "", only: Optional[Iterable[str]] = None
    ) -> bool:
        if new_state not in self.VALID_STATES:
            raise ValueError(f"Invalid job state: {new_state}")
        ts = utc_now()
        allowed = set(only) if only is not None else None
        with contextlib.closing(self.connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT state FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if not row:
                db.rollback()
                raise KeyError(job_id)
            if allowed is not None and row[0] not in allowed:
                db.rollback()
                return False
            if row[0] == "done" and new_state == "done":
                db.rollback()
                return True
            db.execute(
                "UPDATE jobs SET state=?, attempts=attempts+?, detail=?, updated=? WHERE id=?",
                (new_state, int(new_state == "running"), detail, ts, job_id),
            )
            db.execute(
                "INSERT INTO events(ts, job, state, detail) VALUES(?, ?, ?, ?)",
                (ts, job_id, new_state, detail),
            )
            db.commit()
        return True

    def write_status(self) -> dict:
        self.status_dir.mkdir(parents=True, exist_ok=True)
        with guarded_locks([self.status_dir / "status.lock"]):
            rows = self.query("SELECT * FROM jobs ORDER BY unit, stage, number")
            done = sum(1 for r in rows if r["state"] == "done")
            payload = {"done": done, "total": len(rows), "updated": utc_now(), "jobs": rows}
            atomic_write(self.status_dir / "status.json", json.dumps(payload, indent=2) + "\n")
            return payload


def inspect_checkpoint(checkpoint_path: Path, expected_jobs: Optional[Set[str]] = None) -> Tuple[int, int]:
    """Read-only immutable verification of a SQLite checkpoint (integrity_check + schema + job set)."""
    src = Path(checkpoint_path)
    if not src.is_file() or src.is_symlink():
        raise ValueError(f"Missing or unexpected checkpoint: {src}")
    with contextlib.closing(sqlite3.connect(src.resolve().as_uri() + "?immutable=1&mode=ro", uri=True)) as db:
        if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise ValueError("SQLite integrity_check failed")
        if not db.execute("SELECT name FROM sqlite_master WHERE name='events' AND type='table'").fetchone():
            raise ValueError("Checkpoint missing events table")
        if not db.execute("SELECT name FROM sqlite_master WHERE name='jobs' AND type='table'").fetchone():
            raise ValueError("Checkpoint missing jobs table")
        keys = {row[0] for row in db.execute("SELECT id FROM jobs")}
        if expected_jobs is not None and keys != expected_jobs:
            raise ValueError("Checkpoint job set differs from expected catalog")
        max_event = db.execute("SELECT COALESCE(MAX(id), 0) FROM events").fetchone()[0]
        return len(keys), max_event


def backup_checkpoint(
    ledger: JobLedger, checkpoint_path: Path, expected_jobs: Optional[Set[str]] = None
) -> Tuple[int, int]:
    """Create a crash-safe, non-WAL SQLite checkpoint via online db.backup() + fsync + os.replace."""
    if not ledger.db_path.is_file():
        raise FileNotFoundError(ledger.db_path)
    checkpoint_path = Path(checkpoint_path)
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = checkpoint_path.with_name(f".checkpoint-{os.getpid()}.new")
    try:
        with contextlib.closing(ledger.connect()) as src, contextlib.closing(sqlite3.connect(tmp)) as copy:
            src.backup(copy)
            copy.execute("PRAGMA journal_mode=DELETE")
            copy.commit()
        jobs_count, seq = inspect_checkpoint(tmp, expected_jobs=expected_jobs)
        with tmp.open("rb") as fp:
            os.fsync(fp.fileno())
        os.replace(tmp, checkpoint_path)
        return jobs_count, seq
    finally:
        tmp.unlink(missing_ok=True)


def valid_chunk_receipt(
    chunk_path: Path, expected_sig: str, min_bytes: int = 1, expected_fields: Optional[Dict[str, object]] = None
) -> bool:
    rec_path = chunk_path.with_suffix(".json")
    if not (chunk_path.is_file() and rec_path.is_file()):
        return False
    try:
        rec = json.loads(rec_path.read_text("utf-8"))
    except (ValueError, UnicodeError):
        return False
    if not isinstance(rec, dict):
        return False
    size = chunk_path.stat().st_size
    if size < min_bytes:
        return False
    if rec.get("sig") != expected_sig or rec.get("size") != size or rec.get("sha256") != sha256_file(chunk_path):
        return False
    if expected_fields:
        for k, v in expected_fields.items():
            if rec.get(k) != v:
                return False
    return True


def reconcile_pipeline(
    ledger: JobLedger,
    checkpoint_path: Path,
    lock_paths: Sequence[Path],
    chunk_jobs: Sequence[Tuple[str, Path, Dict[str, object]]],
    expected_sig: str,
    package_job_id: str,
    final_output: Path,
    final_receipt: Path,
    min_chunk_bytes: int = 1,
) -> dict:
    """Hold all worker locks, snapshot a consistent backup, and reconcile on-disk receipts against the journal."""
    expected_jobs = {r["id"] for r in ledger.query("SELECT id FROM jobs")}
    with guarded_locks(lock_paths):
        blocked = ledger.query(
            "SELECT id, detail FROM jobs WHERE state='hold' OR (state='failed' AND attempts >= 3)"
        )
        if blocked:
            raise RuntimeError(f"Blocked jobs require inspection: {blocked}")

        jobs_count, seq = backup_checkpoint(ledger, checkpoint_path, expected_jobs=expected_jobs)
        plan: List[Tuple[str, str, str]] = []

        def schedule(job_id: str, target_state: str, reason: str) -> None:
            if ledger.state(job_id) != target_state:
                plan.append((job_id, target_state, reason))

        if final_output.is_file():
            if not final_receipt.is_file():
                raise RuntimeError(f"Keep and inspect unrecognized output: {final_output}")
            try:
                rec = json.loads(final_receipt.read_text("utf-8"))
            except (ValueError, UnicodeError) as exc:
                raise RuntimeError(f"Keep and inspect unrecognized output: {final_output}") from exc
            if not isinstance(rec, dict) or rec.get("hash") != sha256_file(final_output):
                raise RuntimeError(f"Keep and inspect unrecognized output: {final_output}")
            schedule(package_job_id, "done", "Recovered verified export")
        else:
            if ledger.state(package_job_id) in ("done", "running"):
                schedule(package_job_id, "waiting", "Rebuild missing final output")
            for job_id, chunk_path, fields in chunk_jobs:
                if valid_chunk_receipt(chunk_path, expected_sig, min_bytes=min_chunk_bytes, expected_fields=fields):
                    schedule(job_id, "done", "Recovered section with verified SHA-256")
                else:
                    schedule(job_id, "waiting", "Recover missing, interrupted or mismatched section")

        updates = 0
        for job_id, target_state, reason in dict.fromkeys(plan):
            if ledger.change(job_id, target_state, detail=reason):
                updates += 1
        ledger.write_status()
        return {"backup_jobs": jobs_count, "backup_event_seq": seq, "updates": updates}


def verify_and_restore(
    db_path: Path,
    checkpoint_path: Path,
    lock_paths: Sequence[Path],
    expected_jobs: Optional[Set[str]] = None,
    install: bool = False,
) -> dict:
    """Verify a checkpoint or atomically install it while preserving DB + WAL/SHM in a timestamped folder."""
    db_path = Path(db_path).resolve()
    checkpoint_path = Path(checkpoint_path).resolve()
    base = db_path.parent

    with guarded_locks(lock_paths):
        jobs_count, seq = inspect_checkpoint(checkpoint_path, expected_jobs=expected_jobs)
        if not install:
            return {"verified_jobs": jobs_count, "event_seq": seq, "installed": False}

        archive = base / f"prior-database-{time.strftime('%Y%m%d-%H%M%S')}-{time.time_ns() % 1_000_000:06d}"
        archive.mkdir()
        temporary = archive / "validated.sqlite3"
        with checkpoint_path.open("rb") as src, temporary.open("xb") as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
            dst.flush()
            os.fsync(dst.fileno())
        if inspect_checkpoint(temporary, expected_jobs=expected_jobs)[0] != jobs_count:
            raise RuntimeError("Copied checkpoint failed verification")

        family = [db_path, Path(str(db_path) + "-wal"), Path(str(db_path) + "-shm"), Path(str(db_path) + "-journal")]
        if any(p.is_symlink() or (p.exists() and not p.is_file()) for p in family):
            raise RuntimeError("Unexpected symlink or non-file in database family")

        moved: List[Path] = []
        try:
            for p in family:
                if p.exists():
                    p.rename(archive / p.name)
                    moved.append(p)
            os.replace(temporary, db_path)
        except BaseException:
            for p in reversed(moved):
                if not p.exists() and (archive / p.name).exists():
                    (archive / p.name).rename(p)
            raise
        return {
            "verified_jobs": jobs_count,
            "event_seq": seq,
            "installed": True,
            "archived_to": archive,
        }
