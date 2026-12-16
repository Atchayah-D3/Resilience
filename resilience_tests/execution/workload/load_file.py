"""The data file of the bulk load (NL-N-I05a, spec 013): archived order lines to import.

One CSV file on the harness host, written once with a fixed seed (the same bytes every time) and
reused by every run and the pilot: <run root>/bulk-load/order-import.csv, with its record beside it
(order-import.json: generator version, seed, rows, bytes, sha256). The loader sends the file again and
again inside one COPY; the load table numbers the rows itself (import_id), so the file holds every
column but that one and needs no unique numbers.

Rows look like TPC-C's order_line (about 120 bytes each): item_id is uniform over 100,000 items, so
the load's inserts into the item_id index land all over it. The text columns come from fixed pools
drawn from the same seed: what the database writes per row (WAL, pages) depends on the row's size,
not on how varied its letters are (wal_compression is off on the target).

Writing it is refused when it would leave less than HARNESS_FREE_MIN_BYTES free on the harness disk
(NEEDS SIGN-OFF): the run's journals and events need that room. A larger file of the whole load (sent
once) needs only the catalog's file_rows and passes_max changed, and a new file.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import shutil
import string
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

FILE_DIR = "bulk-load"
FILE_NAME = "order-import.csv"
META_NAME = "order-import.json"
GENERATOR_VERSION = 1
SEED = 20261216
HARNESS_FREE_MIN_BYTES = 10 * 1024 ** 3      # left free on the harness disk after writing (NEEDS SIGN-OFF)
EST_ROW_BYTES = 125                          # for the refusal before writing; the record keeps the real size
COLUMNS = ("w_id", "d_id", "o_id", "ol_number", "item_id", "supply_w_id", "quantity", "amount", "delivery_d",
           "dist_info", "note")
ITEMS = 100_000
WAREHOUSES = 1000
POOL = 4096
WRITE_BATCH = 50_000
_ALPHABET = string.ascii_letters + string.digits
_EPOCH = 1_735_689_600                       # 2025-01-01 00:00:00 UTC
_YEAR_S = 365 * 86_400


class LoadFileRefused(RuntimeError):
    """The file cannot be written here (too little room on the harness disk)."""


def data_paths(run_root: Path) -> tuple[Path, Path]:
    """(the CSV file, its record) under the run root (driver_host.run_dir)."""
    base = Path(run_root) / FILE_DIR
    return base / FILE_NAME, base / META_NAME


def read_json(path: Path) -> dict[str, Any]:
    """A JSON record (the pilot's), or {} when it is missing or unreadable."""
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def read_meta(run_root: Path) -> dict[str, Any] | None:
    _, meta = data_paths(run_root)
    try:
        return json.loads(meta.read_text())
    except (OSError, ValueError):
        return None


def rows(seed: int, count: int) -> Iterator[str]:
    """`count` CSV lines (with their newline), the same for the same seed."""
    r = random.Random(seed)
    dist = ["".join(r.choices(_ALPHABET, k=24)) for _ in range(POOL)]
    note = ["".join(r.choices(_ALPHABET + " ", k=40)).strip() or "x" for _ in range(POOL)]
    stamp = [time.strftime("%Y-%m-%d %H:%M:%S+00", time.gmtime(_EPOCH + r.randrange(_YEAR_S))) for _ in range(POOL)]
    rnd = r.random
    for _ in range(count):
        w = int(rnd() * WAREHOUSES) + 1
        cents = int(rnd() * 999_999) + 1
        yield (f"{w},{int(rnd() * 10) + 1},{int(rnd() * 3_000_000) + 1},{int(rnd() * 15) + 1},"
               f"{int(rnd() * ITEMS) + 1},{w if rnd() < 0.99 else int(rnd() * WAREHOUSES) + 1},"
               f"{int(rnd() * 10) + 1},{cents // 100}.{cents % 100:02d},{stamp[int(rnd() * POOL)]},"
               f"{dist[int(rnd() * POOL)]},{note[int(rnd() * POOL)]}\n")


def check_room(directory: Path, wanted_rows: int, free_min_bytes: int = HARNESS_FREE_MIN_BYTES,
               disk_usage: Callable[[Path], Any] = shutil.disk_usage) -> dict[str, int]:
    """Refuse (LoadFileRefused) when writing `wanted_rows` rows would leave less than `free_min_bytes`."""
    directory.mkdir(parents=True, exist_ok=True)
    free = int(disk_usage(directory).free)
    need = wanted_rows * EST_ROW_BYTES
    if free - need < free_min_bytes:
        raise LoadFileRefused(
            f"the data file ({wanted_rows:,} rows, about {need / 1024 ** 3:.1f} GB) would leave "
            f"{(free - need) / 1024 ** 3:.1f} GB free in {directory}, less than the "
            f"{free_min_bytes / 1024 ** 3:.0f} GB the runs need: it needs {(need + free_min_bytes) / 1024 ** 3:.1f} GB "
            f"free there, {free / 1024 ** 3:.1f} GB is")
    return {"free_bytes": free, "need_bytes": need}


def generate(run_root: Path, count: int, seed: int = SEED, free_min_bytes: int = HARNESS_FREE_MIN_BYTES,
             disk_usage: Callable[[Path], Any] = shutil.disk_usage) -> dict[str, Any]:
    """Write the file (to a temporary name first, so a half-written file is never taken for the real
    one) and its record; return the record."""
    path, meta_path = data_paths(run_root)
    check_room(path.parent, count, free_min_bytes, disk_usage)
    tmp = path.with_suffix(".csv.part")
    digest, size, batch = hashlib.sha256(), 0, []
    with open(tmp, "wb") as fh:
        for line in rows(seed, count):
            batch.append(line)
            if len(batch) >= WRITE_BATCH:
                size += _write(fh, digest, batch)
        if batch:
            size += _write(fh, digest, batch)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)
    meta = {"version": GENERATOR_VERSION, "seed": seed, "rows": count, "bytes": size, "sha256": digest.hexdigest(),
            "columns": list(COLUMNS), "created_wall": time.time()}
    meta_path.write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n")
    return meta


def _write(fh: Any, digest: Any, batch: list[str]) -> int:
    data = "".join(batch).encode()
    batch.clear()
    fh.write(data)
    digest.update(data)
    return len(data)


def file_problem(run_root: Path, count: int) -> str | None:
    """Why the file cannot be used for a load of `count` rows per pass, or None. Checked by size and
    record (cheap); the content's hash is kept in the record as evidence."""
    path, meta_path = data_paths(run_root)
    meta = read_meta(run_root)
    if meta is None:
        return f"no data file record at {meta_path}"
    if meta.get("version") != GENERATOR_VERSION:
        return f"the data file was written by generator version {meta.get('version')}, this is {GENERATOR_VERSION}"
    if int(meta.get("rows") or 0) != count:
        return f"the data file has {meta.get('rows')} rows, the scenario's file_rows is {count}"
    try:
        size = path.stat().st_size
    except OSError:
        return f"the data file {path} is missing"
    if size != int(meta.get("bytes") or -1):
        return f"the data file {path} is {size} bytes, its record says {meta.get('bytes')}"
    return None


def ensure_file(run_root: Path, count: int, **kwargs: Any) -> tuple[dict[str, Any], bool]:
    """(the record, True when it was written now): reused while it is usable for `count` rows."""
    if file_problem(run_root, count) is None:
        meta = read_meta(run_root)
        assert meta is not None
        return meta, False
    return generate(run_root, count, **kwargs), True
