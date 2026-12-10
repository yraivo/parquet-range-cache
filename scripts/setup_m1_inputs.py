#!/usr/bin/env python3
"""Fetch and verify pinned M1 inputs in isolated project subdirectories.

Uses only the Python standard library so no system/global site-packages are modified.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import sys
import time
import urllib.request
import zlib
import zipfile
from pathlib import Path

SOCKET_IO_TIMEOUT_SEC = 30
MAX_FILE_DOWNLOAD_WALL_SEC = 180

WHEEL_FILENAME = "pyarrow-26.0.1-cp311-cp311-win_amd64.whl"
WHEEL_URL = (
    "https://files.pythonhosted.org/packages/bf/aa/"
    "afb7321eaed5f65332aa691fcd892bf67d0289e2ba884c8ce592d3188a26/"
    "pyarrow-26.0.1-cp311-cp311-win_amd64.whl"
)
WHEEL_SHA256 = "5f681458e4fb81aefef50d3a8a432fe92f8480a87693616f9d95e95ceac8844c"

TLC_FILENAME = "yellow_tripdata_2024-01.parquet"
TLC_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
TLC_SHA256 = "c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510"


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def crc32_file(path: Path) -> int:
    crc = 0
    with path.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            crc = zlib.crc32(chunk, crc)
    return crc & 0xFFFFFFFF


def ensure_file(url: str, dest: Path, expected_sha256: str, max_wall_sec: float = MAX_FILE_DOWNLOAD_WALL_SEC) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists():
        actual = sha256_file(dest)
        if actual == expected_sha256:
            print(f"[ok] cached {dest.name} ({dest.stat().st_size} bytes, sha256={actual})", flush=True)
            return
        print(f"[warn] sha256 mismatch on {dest.name}, re-downloading...", flush=True)
        dest.unlink()

    tmp_dest = dest.with_suffix(dest.suffix + ".tmp")
    tmp_dest.unlink(missing_ok=True)
    print(
        f"[download] {url} -> {dest.name} (io_timeout={SOCKET_IO_TIMEOUT_SEC}s, wall_deadline={max_wall_sec}s)",
        flush=True,
    )
    hasher = hashlib.sha256()
    total_bytes = 0
    t0 = time.monotonic()
    last_log = t0
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "parquet-range-cache-m1/1.0"})
        with urllib.request.urlopen(req, timeout=min(SOCKET_IO_TIMEOUT_SEC, max(0.2, max_wall_sec))) as resp, tmp_dest.open("wb") as out:
            raw_sock = getattr(getattr(getattr(resp, "fp", None), "raw", None), "_sock", None)
            while True:
                now = time.monotonic()
                remaining = max_wall_sec - (now - t0)
                if remaining <= 0:
                    raise TimeoutError(f"Total download wall-clock deadline ({max_wall_sec}s) exceeded")
                if raw_sock is not None:
                    raw_sock.settimeout(min(SOCKET_IO_TIMEOUT_SEC, max(0.05, remaining)))
                chunk = resp.read1(64 * 1024) if hasattr(resp, "read1") else resp.read(16 * 1024)
                if not chunk:
                    break
                out.write(chunk)
                hasher.update(chunk)
                total_bytes += len(chunk)
                if (now - last_log) >= 10.0:
                    print(f"[download-progress] {dest.name}: {total_bytes} bytes ({now - t0:.1f}s)", flush=True)
                    last_log = now
    except Exception as exc:
        tmp_dest.unlink(missing_ok=True)
        raise RuntimeError(f"Download failed for {dest.name}: {type(exc).__name__}") from None

    actual = hasher.hexdigest()
    if actual != expected_sha256:
        tmp_dest.unlink(missing_ok=True)
        raise RuntimeError(f"SHA-256 mismatch for {dest.name}: expected {expected_sha256}, got {actual}")
    os.replace(tmp_dest, dest)
    print(f"[ok] downloaded {dest.name} ({total_bytes} bytes, sha256={actual})", flush=True)


def verify_unpacked_against_wheel_manifest(wheel_path: Path, unpack_dir: Path) -> bool:
    if not unpack_dir.is_dir():
        return False
    with zipfile.ZipFile(wheel_path, "r") as zf:
        for info in zf.infolist():
            if info.is_dir():
                continue
            member_path = unpack_dir / info.filename
            if not member_path.is_file():
                return False
            if member_path.stat().st_size != info.file_size:
                return False
            if crc32_file(member_path) != (info.CRC & 0xFFFFFFFF):
                return False
    return True


def ensure_unpacked_wheel(wheel_path: Path, unpack_dir: Path, project_root: Path) -> None:
    if verify_unpacked_against_wheel_manifest(wheel_path, unpack_dir):
        print(
            f"[ok] verified all wheel members (size+CRC32) at {unpack_dir.relative_to(project_root)}",
            flush=True,
        )
        return

    if unpack_dir.exists():
        print(
            f"[warn] unpacked directory failed member size/CRC32 check at {unpack_dir.relative_to(project_root)}, rebuilding...",
            flush=True,
        )
        shutil.rmtree(unpack_dir)

    tmp_unpack = unpack_dir.with_name(unpack_dir.name + ".tmp")
    if tmp_unpack.exists():
        shutil.rmtree(tmp_unpack)

    print(f"[unpack] {wheel_path.name} -> {unpack_dir.relative_to(project_root)}", flush=True)
    tmp_unpack.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(wheel_path, "r") as zf:
        zf.extractall(tmp_unpack)

    if not verify_unpacked_against_wheel_manifest(wheel_path, tmp_unpack):
        shutil.rmtree(tmp_unpack, ignore_errors=True)
        raise RuntimeError("Unpacked wheel failed full member size/CRC32 verification")

    os.replace(tmp_unpack, unpack_dir)
    print(f"[ok] unpacked and CRC32-verified {unpack_dir.relative_to(project_root)}", flush=True)


def main() -> int:
    wall_cap = float(os.environ.get("PRC_MAX_DOWNLOAD_WALL_SEC", str(MAX_FILE_DOWNLOAD_WALL_SEC)))
    project_root = Path(__file__).resolve().parents[1]
    wheel_path = project_root / "third_party" / "wheels" / WHEEL_FILENAME
    unpack_dir = project_root / "third_party" / "pyarrow-26.0.1-cp311-win_amd64"
    dataset_path = project_root / "data" / TLC_FILENAME

    ensure_file(WHEEL_URL, wheel_path, WHEEL_SHA256, max_wall_sec=wall_cap)
    ensure_unpacked_wheel(wheel_path, unpack_dir, project_root)
    ensure_file(TLC_URL, dataset_path, TLC_SHA256, max_wall_sec=wall_cap)
    return 0


if __name__ == "__main__":
    sys.exit(main())
