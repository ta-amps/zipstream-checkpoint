# zipstream-checkpoint

MIT-licensed (`$0`, free offline use) zero-dependency Python 3.9+ library and CLI for zero-duplication virtual ZIP manifest streaming, prefix-verified resumable exports with exclusive linkless atomic publication, macOS APFS `clonefile()` copy-on-write extraction/compaction, and `fcntl.flock`-guarded SQLite WAL `db.backup()` checkpointing and atomic restore.

Verified on **2026-12-29** with Python `3.9.6` on macOS APFS (**19/19 passing tests**).

## Quick start

Run the full isolated temp-directory test suite (zero external dependencies):

```bash
python3 -m unittest discover -s tests -v
```

Run the self-contained CLI demo (creates a virtual ZIP with `0` duplicate media bytes, extracts via APFS `clonefile`, and creates/verifies a SQLite WAL checkpoint):

```bash
python3 -m zipstream_checkpoint demo
```

## Verified measurements & guarantees (2026-12-29)

### 1. Zero-duplication virtual ZIP streaming (`zipstream_checkpoint/stream.py`)

- **`0` duplicate stored-media bytes**: `build_manifest()` (`version=1`) generates deterministic Stored-mode ZIP local headers, central directory, and EOCD on the fly while reading referenced media files directly from disk in **`512 KiB`** (`524,288`-byte) streaming chunks.
- **100% SHA-256 byte-for-byte reconstruction (`version=2`)**: `index_existing_zip()` records inline local/central ZIP headers (`base64`) and disk byte extents for existing Stored-media ZIP archives, deleting the duplicate `.zip` copy while reconstructing the exact original archive byte-for-byte (`100%` SHA-256 match verified in `tests/test_kit_output.py::test_version2_exact_zip_reconstruction`).
- **HTTP/1.1 `Range` & `If-Range` streaming**: `ArchiveHandler` and `parse_http_range()` serve random-access `206 Partial Content` slices with strong SHA-256 `ETag` matching and `416 Range Not Satisfiable` guards without materializing a temporary ZIP file.

### 2. Prefix-verified resumable export & linkless atomic publish (`zipstream_checkpoint/publish.py`)

| Guard | Enforced threshold / mechanism |
| --- | --- |
| Streaming chunk size | `512 KiB` (`524,288` bytes) |
| Periodic `fsync` & space re-check | Every **`8 MiB`** (`8,388,608` bytes) |
| Default free-disk reserve floor | **`2.5 GiB`** (exits with status `2` before exhausting volume space) |
| Partial-file open flags | `O_RDWR \| O_APPEND \| O_NOFOLLOW \| O_NONBLOCK` + `fcntl.flock(LOCK_EX \| LOCK_NB)` + `st_nlink == 1` |
| Prefix verification | Byte-for-byte check of `0..at` against `VirtualZip.blocks(0, at)` before appending |
| Exclusive atomic publish | `os.link()` first; linkless fallback to macOS `renamex_np(..., RENAME_EXCL=4)` or Linux `renameat2(..., RENAME_NOREPLACE=1)` |

- **Verified fault cases (`tests/test_kit_output.py`)**: Interrupting mid-stream at `43,332` bytes and resuming produces an identical `zipfile.testzip() == None` archive with zero leftover `.part` files; single-byte tampered prefixes, symlinks, hardlinked `.part` files (`st_nlink > 1`), false digests, low-space reserves (exit code `2`), and existing destination files under linkless `ENOTSUP` are all rejected without clobbering existing data.

### 3. APFS `clonefile()` CoW extraction & deduplication (`zipstream_checkpoint/cow.py`)

- **`clonefile_verified()`**: Calls macOS `libSystem.B.dylib` `clonefile()` to clone matching files (`>= 4,096` bytes during virtual ZIP extraction; `90,000` to `100,000,000` bytes during `compact_duplicates()`) to a separate writable inode (`not os.path.samefile(dest, src)`) verified by SHA-256. Writing to a cloned file leaves the source bytes untouched (Copy-on-Write isolation).
- **Safe compaction (`tests/test_cow.py`)**: Deduplicates identical regular single-link files (`st_nlink == 1`, matching UID, zero extended attributes via `listxattr`) while skipping protected master filenames (`master.mp4`, `section.h264`, `source.png`) and multi-link files; saves `200,000` bytes across two `100,000`-byte duplicates on macOS APFS.

### 4. `flock`-guarded SQLite WAL checkpoint, reconciliation & atomic restore (`zipstream_checkpoint/checkpoint.py`)

- **WAL durability**: Opens SQLite with `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=FULL`, and `PRAGMA busy_timeout=30000` (`30 seconds`). Abrupt process termination (`os._exit(23)`) inside `BEGIN IMMEDIATE` rolls back uncommitted updates cleanly.
- **Consistent online backup**: `backup_checkpoint()` copies via SQLite `db.backup()`, switches the copy to `PRAGMA journal_mode=DELETE`, verifies `PRAGMA integrity_check == [('ok',)]` in `immutable=1&mode=ro` URI mode, calls `os.fsync()`, and installs atomically via `os.replace()`.
- **Worker-lock reconciliation (`tests/test_recovery.py`)**: Acquires non-blocking `fcntl.flock(LOCK_EX | LOCK_NB)` on all stage lockfiles (`RuntimeError` if any worker holds a lock), salvages SHA-256-verified chunk receipts, rejects same-size tampered chunks, `.part` remnants, stale build signatures, and malformed JSON receipts, protects unrecognized final outputs, and re-runs idempotently with `0` extra events.
- **Atomic restore (`tests/test_restore.py`)**: `verify_and_restore(..., install=True)` re-verifies a copied checkpoint, moves existing `.sqlite3`, `-wal`, `-shm`, and `-journal` files into a timestamped `prior-database-*` directory (with full rollback on error), atomically installs the verified checkpoint, and refuses corrupt checkpoints without disturbing the active database.

## CLI commands

```bash
python3 -m zipstream_checkpoint demo
python3 -m zipstream_checkpoint verify manifest.json --root .
python3 -m zipstream_checkpoint export manifest.json --root . --dest ./exports --floor 2.5
python3 -m zipstream_checkpoint checkpoint --db queue.sqlite3 --out work/checkpoint.sqlite3
python3 -m zipstream_checkpoint checkpoint --db queue.sqlite3 --out work/checkpoint.sqlite3 --restore
```

## Repository layout

- `zipstream_checkpoint/stream.py` — `VirtualZip`, `RangeFile`, `build_manifest`, `index_existing_zip`, `parse_http_range`, `ArchiveHandler`
- `zipstream_checkpoint/publish.py` — `publish_exclusive`, `verified_file`, `resume_export`
- `zipstream_checkpoint/cow.py` — `clonefile_verified`, `extract_virtual_zip`, `compact_duplicates`
- `zipstream_checkpoint/checkpoint.py` — `JobLedger`, `guarded_locks`, `backup_checkpoint`, `reconcile_pipeline`, `inspect_checkpoint`, `verify_and_restore`
- `zipstream_checkpoint/cli.py` — standalone CLI
- `tests/test_kit_output.py`, `tests/test_recovery.py`, `tests/test_restore.py`, `tests/test_cow.py` — 19 isolated temp-dir tests

## License

MIT License — Copyright (c) 2026 ta-amps. See [LICENSE](LICENSE).
