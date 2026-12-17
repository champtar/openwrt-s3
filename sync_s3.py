#!/usr/bin/env python3
"""Incremental sync of a local directory tree to OVH S3 with sha256sums, .rclonelink symlinks, mtime, HTTP headers, ACL, stale cleanup, _dirindex manifests, single-pass local scan, and byte-level progress."""

from __future__ import annotations

import argparse
import base64
import binascii
import fnmatch
import hashlib
import io
import json
import logging
import math
import mimetypes
import os
import posixpath
import re
import shutil
import stat
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

# ---------------------------------------------------------------------------
# Configuration (can also be overridden via CLI flags or environment variables)
# ---------------------------------------------------------------------------
CONFIG = {
    # OVH S3 endpoint & region (e.g., gra, sbg, rbx, bhs, de, uk, waw, ca-east-tor)
    "endpoint_url": os.getenv("OVH_S3_ENDPOINT", "https://s3.gra.io.cloud.ovh.net"),
    "region_name": os.getenv("OVH_S3_REGION", "gra"),
    "bucket": os.getenv("OVH_S3_BUCKET", "my-releases-bucket"),
    # Credentials (defaults to standard AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY env vars)
    "aws_access_key_id": os.getenv("AWS_ACCESS_KEY_ID"),
    "aws_secret_access_key": os.getenv("AWS_SECRET_ACCESS_KEY"),
    # Local root directory and optional remote key prefix
    "local_root": ".",
    "s3_prefix": "",
    # Sync only specific directory subtrees relative to local_root (empty list = sync entire tree)
    # Example: ["25.12.6/targets/x86/64/kmods", "25.12.6/packages"]
    "include_paths": [],
    # Glob patterns relative to local_root to skip
    "exclude_patterns": ["*.tmp", ".DS_Store"],
    # Symlinks are always uploaded as .rclonelink text objects containing the link target (rclone --links)
    "rclonelink_suffix": ".rclonelink",
    # Parallel worker count
    "max_workers": 8,
    # Manifest filename to look for in folders
    "sha256sums_filename": "sha256sums",
    # Canned ACL applied to uploaded objects (set to "" or None to omit ACL header)
    "acl": "public-read",
    # Shadow _dirindex/<path>/dirindex.json generation (avoids HEAD calls on next sync and in index generator)
    "generate_dirindex": True,
    "dirindex_prefix": "_dirindex",
    "dirindex_cache_control": "public, max-age=60, must-revalidate",
    # Canned ACL for _dirindex objects ("" / None keeps them private; set "public-read" to expose publicly)
    "dirindex_acl": "",
    # HTTP system headers
    "set_content_type": True,
    "set_cache_control": True,
    "cache_control_mutable": "public, max-age=60, must-revalidate",
    "cache_control_immutable": "public, max-age=31536000, immutable",
    "mutable_file_patterns": [
        "sha256sums",
        "md5sums",
        "index.json",
        "Packages",
        "Packages.*",
        "Release",
        "Release.*",
    ],
    # Incremental sync (verified via ListObjectsV2 + _dirindex or native x-amz-checksum-sha256)
    "incremental": True,
    # Preserve local file/symlink mtime in S3 user metadata (x-amz-meta-mtime)
    "preserve_mtime": True,
    "mtime_metadata_key": "mtime",
    "mtime_precision": 0,  # Decimal places to round Unix timestamp (0 = whole seconds)
    # Remove remote objects under the synced prefix/subpaths that no longer exist locally
    "delete_stale": False,
    # Keep generated directory index.html files when deleting stale remote objects
    "delete_index_html": False,
    # Output & progress settings
    "show_uploaded": False,       # Log each uploaded file path (disabled by default)
    "show_progress": True,        # Show scan progress, S3 listing progress, and byte-weighted upload ETA
    "progress_interval": 5.0,     # Seconds between progress log lines when stderr is not a TTY
    # Dry run mode (validate manifests and simulate sync without modifying S3)
    "dry_run": False,
}

DIRINDEX_VERSION = 1
DIRINDEX_FILENAME = "dirindex.json"

# Matches standard GNU sha256sum lines:
# <64-hex> *path/to/file  OR  <64-hex>  path/to/file  OR  <64-hex> *./path/to/file
SHA256SUMS_RE = re.compile(r"^([0-9a-fA-F]{64})\s+[\*\s]?(?:\./)?(.+)$")
SINGLE_PUT_MAX_BYTES = 5 * 1024 * 1024 * 1024  # 5 GiB single PutObject limit
DELETE_BATCH_SIZE = 1000  # S3 DeleteObjects API limit per request
HASH_CHUNK_BYTES = 1024 * 1024  # 1 MiB streaming hash buffer
BYTES_PER_MB = 1_000_000  # Decimal MB for transfer speed and volume display

CHECKSUM_ERROR_CODES = frozenset(
    {"BadDigest", "InvalidDigest", "XAmzContentSHA256Mismatch"}
)

EXACT_CONTENT_TYPES = {
    "sha256sums": "text/plain; charset=utf-8",
    "md5sums": "text/plain; charset=utf-8",
    "packages": "text/plain; charset=utf-8",
    "packages.manifest": "text/plain; charset=utf-8",
    "release": "text/plain; charset=utf-8",
}

SUFFIX_CONTENT_TYPES = (
    (".rclonelink", "text/plain; charset=utf-8"),
    (".tar.zst", "application/zstd"),
    (".tar.gz", "application/gzip"),
    (".tar.xz", "application/x-xz"),
    (".tar.bz2", "application/x-bzip2"),
    (".buildinfo", "text/plain; charset=utf-8"),
    (".manifest", "text/plain; charset=utf-8"),
    (".sha256", "text/plain; charset=utf-8"),
    (".txt", "text/plain; charset=utf-8"),
    (".log", "text/plain; charset=utf-8"),
    (".asc", "text/plain; charset=utf-8"),
    (".pub", "text/plain; charset=utf-8"),
    (".json", "application/json"),
    (".zst", "application/zstd"),
    (".gz", "application/gzip"),
    (".ipk", "application/gzip"),
    (".apk", "application/octet-stream"),
    (".tar", "application/x-tar"),
    (".xz", "application/x-xz"),
    (".bz2", "application/x-bzip2"),
    (".zip", "application/zip"),
    (".bin", "application/octet-stream"),
    (".img", "application/octet-stream"),
    (".itb", "application/octet-stream"),
    (".iso", "application/octet-stream"),
    (".sig", "application/octet-stream"),
)

logger = logging.getLogger("ovh-s3-sync")


@dataclass(frozen=True)
class SyncItem:
    """Represents a local file or symlink (.rclonelink stub) scheduled for sync."""

    local_path: Path
    s3_key: str
    size: int
    norm_mtime: str
    is_symlink: bool = False
    link_target_bytes: bytes | None = None


def _extract_s3_error(exc: ClientError) -> tuple[str, str]:
    """Return (error_code, error_message) from a botocore ClientError."""
    err = exc.response.get("Error", {})
    code = str(
        err.get("Code")
        or exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        or "ClientError"
    )
    message = str(err.get("Message") or str(exc))
    return code, message


def normalize_s3_prefix(raw: str) -> str:
    """Normalize an S3 prefix to a slash-trimmed POSIX path ('' for bucket root)."""
    text = raw.strip().replace("\\", "/")
    parts = [p for p in text.split("/") if p and p != "."]
    if any(p == ".." for p in parts):
        raise ValueError(f"Invalid S3 prefix containing '..': {raw!r}")
    return "/".join(parts)


def is_prefix_within(path: str, parent: str) -> bool:
    """Return True if normalized POSIX path equals parent or is nested inside parent."""
    return parent == "" or path == parent or path.startswith(f"{parent}/")


def _join_key(dpath: str, name: str) -> str:
    return f"{dpath}/{name}" if dpath else name


def is_under_dirindex(key: str, dirindex_prefix: str) -> bool:
    """Return True if key equals or resides inside dirindex_prefix."""
    clean = dirindex_prefix.strip("/")
    return bool(clean) and (key == clean or key.startswith(f"{clean}/"))


def dir_to_dirindex_key(dpath: str, dirindex_prefix: str) -> str:
    """Map a normalized directory path ('' or 'releases/25.12.6') to its shadow dirindex.json key."""
    clean_root = dirindex_prefix.strip("/")
    clean_dir = dpath.strip("/")
    return (
        f"{clean_root}/{clean_dir}/{DIRINDEX_FILENAME}"
        if clean_dir
        else f"{clean_root}/{DIRINDEX_FILENAME}"
    )


def dirindex_key_to_dir(key: str, dirindex_prefix: str) -> str | None:
    """Inverse of dir_to_dirindex_key; returns None if key is not a dirindex.json under prefix."""
    clean_root = dirindex_prefix.strip("/")
    if not clean_root:
        return None
    if key == f"{clean_root}/{DIRINDEX_FILENAME}":
        return ""
    suffix = f"/{DIRINDEX_FILENAME}"
    prefix = f"{clean_root}/"
    if key.startswith(prefix) and key.endswith(suffix):
        return key[len(prefix) : -len(suffix)]
    return None


def _ancestor_dirs_for_scopes(scope_dirs: list[str]) -> list[str]:
    """Return unique ancestor dirs strictly above scope_dirs, ordered shallowest-first."""
    if "" in scope_dirs:
        return []
    ancestors: set[str] = set()
    for dpath in scope_dirs:
        curr = posixpath.dirname(dpath)
        while True:
            ancestors.add(curr)
            if curr == "":
                break
            curr = posixpath.dirname(curr)
    return sorted(ancestors, key=lambda d: (-1 if d == "" else d.count("/"), d))


def detect_content_type(item: SyncItem) -> str:
    """Return an explicit Content-Type appropriate for release artifacts or .rclonelink stubs."""
    if item.is_symlink:
        return "text/plain; charset=utf-8"

    name_lower = item.local_path.name.lower()
    if name_lower in EXACT_CONTENT_TYPES:
        return EXACT_CONTENT_TYPES[name_lower]

    for suffix, mime_type in SUFFIX_CONTENT_TYPES:
        if name_lower.endswith(suffix):
            return mime_type

    guessed, _ = mimetypes.guess_type(item.local_path.name)
    return guessed or "application/octet-stream"


def detect_cache_control(item: SyncItem, cfg: dict) -> str:
    """Return short-lived Cache-Control for mutable manifests/symlinks and immutable caching for artifacts."""
    if item.is_symlink:
        return cfg["cache_control_mutable"]
    if any(
        fnmatch.fnmatch(item.local_path.name, pat)
        for pat in cfg["mutable_file_patterns"]
    ):
        return cfg["cache_control_mutable"]
    return cfg["cache_control_immutable"]


def normalize_mtime(raw_mtime: float, precision: int = 0) -> str:
    """Round a Unix timestamp and return its canonical string representation."""
    if precision <= 0:
        return str(int(round(raw_mtime)))
    return f"{round(raw_mtime, precision):.{precision}f}"


def _mtime_json_value(norm_mtime: str, precision: int = 0) -> int | float:
    """Convert a canonical mtime string to an int (precision 0) or float (precision over 0) for JSON."""
    if precision <= 0:
        return int(round(float(norm_mtime)))
    return round(float(norm_mtime), precision)


def _decode_link_target(target_bytes: bytes | None) -> str:
    return "" if target_bytes is None else target_bytes.decode("utf-8", errors="replace")


def parse_remote_mtime(raw_value: str | None, precision: int = 0) -> str | None:
    """Parse and round a remote metadata mtime string, returning None if missing or invalid."""
    if raw_value is None:
        return None
    text = raw_value.strip()
    if not text:
        return None
    try:
        epoch = float(text)
        return normalize_mtime(epoch, precision) if math.isfinite(epoch) else None
    except (ValueError, OverflowError):
        return None


def format_duration(seconds: float) -> str:
    """Format seconds into MM:SS or HH:MM:SS."""
    total_sec = max(0, int(round(seconds)))
    hours, rem = divmod(total_sec, 3600)
    minutes, secs = divmod(rem, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}" if hours else f"{minutes:02d}:{secs:02d}"


def format_bytes(num_bytes: int) -> str:
    """Format a byte count using MB or GB."""
    if num_bytes >= 1_000_000_000:
        return f"{num_bytes / 1_000_000_000:.2f} GB"
    return f"{num_bytes / BYTES_PER_MB:.1f} MB"


def format_byte_progress(processed: int, total: int) -> str:
    """Format processed/total bytes using a consistent unit (MB or GB)."""
    scale, unit = (1_000_000_000, "GB") if total >= 1_000_000_000 else (BYTES_PER_MB, "MB")
    return f"{processed / scale:.1f}/{total / scale:.1f} {unit}"


class _BaseProgressTracker:
    """Shared thread-safe TTY/log ticker lifecycle for progress reporters."""

    def __init__(self, enabled: bool = True, log_interval: float = 5.0):
        self.enabled = enabled
        self.log_interval = max(0.5, float(log_interval))
        self.is_tty = sys.stderr.isatty()
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._line_drawn = False
        self._finished = False
        self._start_time = time.monotonic()
        self._last_tty_draw = 0.0
        self._thread: threading.Thread | None = None

    def render_line_unlocked(
        self, now: float | None = None, final: bool = False
    ) -> str:
        raise NotImplementedError

    def start(self, thread_name: str = "progress-ticker") -> None:
        if not self.enabled:
            return
        now = time.monotonic()
        self._start_time = now
        if self.is_tty:
            with self._lock:
                self.draw_tty_unlocked(now)
        self._thread = threading.Thread(
            target=self._ticker_loop, name=thread_name, daemon=True
        )
        self._thread.start()

    def clear_tty_unlocked(self) -> None:
        if self.is_tty and self._line_drawn:
            sys.stderr.write("\r\033[K")
            sys.stderr.flush()
            self._line_drawn = False

    def draw_tty_unlocked(self, now: float | None = None) -> None:
        if self.is_tty and self.enabled and not self._finished:
            if now is None:
                now = time.monotonic()
            sys.stderr.write(f"\r\033[K{self.render_line_unlocked(now)}")
            sys.stderr.flush()
            self._line_drawn = True
            self._last_tty_draw = now

    def _maybe_draw_tty_unlocked(self, force: bool = False) -> None:
        if self.is_tty and not self._finished:
            now = time.monotonic()
            if force or now - self._last_tty_draw >= 0.15:
                self.draw_tty_unlocked(now)

    def _ticker_loop(self) -> None:
        tick = 0.5 if self.is_tty else self.log_interval
        while not self._stop_event.wait(tick):
            with self._lock:
                if self._finished:
                    return
                now = time.monotonic()
                if self.is_tty:
                    self.draw_tty_unlocked(now)
                    continue
                line = self.render_line_unlocked(now)
            logger.info("%s", line)

    def finish(self) -> None:
        if not self.enabled:
            return
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=1.0)

        with self._lock:
            if self._finished:
                return
            self._finished = True
            line = self.render_line_unlocked(time.monotonic(), final=True)
            if self.is_tty:
                sys.stderr.write(f"\r\033[K{line}\n")
                sys.stderr.flush()
                self._line_drawn = False
                return

        logger.info("%s", line)


class ScanProgressTracker(_BaseProgressTracker):
    """Progress reporter for local scan, manifest parsing, S3 listing, and dirindex ops."""

    def __init__(
        self,
        label: str,
        total: int | None = None,
        enabled: bool = True,
        log_interval: float = 5.0,
    ):
        super().__init__(
            enabled=enabled and (total is None or total > 0),
            log_interval=log_interval,
        )
        self.label = label
        self.total = total
        self.current = 0
        self.status = ""
        self.path = ""

    def update(
        self,
        current: int | None = None,
        status: str | None = None,
        path: str | None = None,
        force_draw: bool = False,
    ) -> None:
        if not self.enabled:
            return
        with self._lock:
            if current is not None:
                self.current = current
            if status is not None:
                self.status = status
            if path is not None:
                self.path = path
            self._maybe_draw_tty_unlocked(force=force_draw)

    def render_line_unlocked(
        self, now: float | None = None, final: bool = False
    ) -> str:
        elapsed = (time.monotonic() if now is None else now) - self._start_time
        parts: list[str] = []
        if self.total is not None and self.total > 0:
            pct = min(100.0, self.current / self.total * 100.0)
            parts.append(f"{self.label}: {self.current}/{self.total} ({pct:5.1f}%)")
        else:
            parts.append(self.label)

        if self.status:
            parts.append(self.status)
        parts.append(f"Elapsed: {format_duration(elapsed)}")

        if not final and self.total is not None and self.total > 0:
            if self.current <= 0 or elapsed <= 0:
                eta_str = "--:--"
            elif self.current >= self.total:
                eta_str = "00:00"
            else:
                eta_str = format_duration(
                    (self.total - self.current) / (self.current / elapsed)
                )
            parts.append(f"ETA: {eta_str}")

        base = " | ".join(parts)
        if final or not self.path:
            return base

        if self.is_tty:
            cols = shutil.get_terminal_size(fallback=(100, 24)).columns
            max_path_len = cols - len(base) - 4
        else:
            max_path_len = 60

        if max_path_len < 16:
            return base
        shown = (
            self.path
            if len(self.path) <= max_path_len
            else self.path[: max_path_len - 3] + "..."
        )
        return f"{base} | {shown}"


class ProgressTracker(_BaseProgressTracker):
    """Byte-weighted progress, MB/s transfer speed, runtime, and ETA reporter."""

    def __init__(
        self,
        total_files: int,
        total_bytes: int,
        enabled: bool = True,
        log_interval: float = 5.0,
    ):
        super().__init__(enabled=enabled and total_files > 0, log_interval=log_interval)
        self.total_files = max(0, total_files)
        self.total_bytes = max(0, total_bytes)
        self.completed_files = 0
        self.uploaded_files = 0
        self.skipped_files = 0
        self.rejected_files = 0
        self.processed_bytes = 0
        self.uploaded_bytes = 0

    def record_bytes(self, delta_bytes: int, is_upload: bool = True) -> None:
        if not self.enabled or delta_bytes <= 0:
            return
        with self._lock:
            self.processed_bytes = min(
                self.total_bytes, self.processed_bytes + delta_bytes
            )
            if is_upload:
                self.uploaded_bytes += delta_bytes
            self._maybe_draw_tty_unlocked()

    def finish_file(self, status: str, remaining_file_bytes: int) -> None:
        if not self.enabled:
            return
        extra = max(0, remaining_file_bytes)
        with self._lock:
            self.completed_files += 1
            self.processed_bytes = min(self.total_bytes, self.processed_bytes + extra)
            if status == "uploaded":
                self.uploaded_files += 1
                self.uploaded_bytes += extra
            elif status == "skipped":
                self.skipped_files += 1
            else:
                self.rejected_files += 1
            self.draw_tty_unlocked(time.monotonic())

    def render_line_unlocked(
        self, now: float | None = None, final: bool = False
    ) -> str:
        elapsed = (time.monotonic() if now is None else now) - self._start_time
        remaining_files = max(0, self.total_files - self.completed_files)
        remaining_bytes = max(0, self.total_bytes - self.processed_bytes)

        if self.total_bytes > 0:
            pct = self.processed_bytes / self.total_bytes * 100.0
            if self.processed_bytes == 0 or elapsed <= 0:
                eta_str = "--:--"
            elif remaining_bytes == 0:
                eta_str = "00:00"
            else:
                eta_str = format_duration(
                    remaining_bytes / (self.processed_bytes / elapsed)
                )
        else:
            pct = (
                (self.completed_files / self.total_files * 100.0)
                if self.total_files
                else 100.0
            )
            if self.completed_files == 0 or elapsed <= 0:
                eta_str = "--:--"
            elif remaining_files == 0:
                eta_str = "00:00"
            else:
                eta_str = format_duration(
                    remaining_files / (self.completed_files / elapsed)
                )

        mb_per_sec = (
            (self.uploaded_bytes / BYTES_PER_MB / elapsed) if elapsed > 0 else 0.0
        )

        return (
            f"Progress: {self.completed_files}/{self.total_files} ({pct:5.1f}%) | "
            f"{format_byte_progress(self.processed_bytes, self.total_bytes)} | "
            f"Rem: {remaining_files} | "
            f"Up: {self.uploaded_files} Skip: {self.skipped_files} Err: {self.rejected_files} | "
            f"{mb_per_sec:5.2f} MB/s | "
            f"Elapsed: {format_duration(elapsed)} | ETA: {eta_str}"
        )


class _ProgressFileReader:
    """Binary stream wrapper tracking monotonic read offsets and optional sequential SHA-256."""

    def __init__(
        self,
        fh,
        tracker: ProgressTracker,
        high_water_bytes: int = 0,
        track_upload: bool = True,
        compute_sha256: bool = False,
    ):
        self._fh = fh
        self._tracker = tracker
        self._track_upload = track_upload
        self.high_water_bytes = high_water_bytes
        self._compute_sha256 = compute_sha256
        self._hasher = hashlib.sha256() if compute_sha256 else None
        self._hash_pos = 0
        self._hash_valid = compute_sha256

    def read(self, size: int = -1) -> bytes:
        before_pos = self._fh.tell() if self._hash_valid else 0
        data = self._fh.read(size)
        if data:
            if self._hash_valid and self._hasher is not None:
                if before_pos == self._hash_pos:
                    self._hasher.update(data)
                    self._hash_pos += len(data)
                else:
                    self._hash_valid = False
            pos = self._fh.tell()
            if pos > self.high_water_bytes:
                delta = pos - self.high_water_bytes
                self.high_water_bytes = pos
                self._tracker.record_bytes(delta, is_upload=self._track_upload)
        return data

    def seek(self, offset: int, whence: int = os.SEEK_SET) -> int:
        new_pos = self._fh.seek(offset, whence)
        if self._compute_sha256 and new_pos == 0:
            self._hasher = hashlib.sha256()
            self._hash_pos = 0
            self._hash_valid = True
        return new_pos

    def tell(self) -> int:
        return self._fh.tell()

    def fileno(self) -> int:
        return self._fh.fileno()

    def sha256_hex(self, expected_size: int) -> str | None:
        if (
            self._hash_valid
            and self._hasher is not None
            and self._hash_pos == expected_size
        ):
            return self._hasher.hexdigest()
        return None

    def __enter__(self):
        self._fh.__enter__()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return self._fh.__exit__(exc_type, exc_val, exc_tb)


class ProgressAwareHandler(logging.StreamHandler):
    """StreamHandler that clears and redraws the active TTY progress line around log messages."""

    def __init__(self, stream=None):
        super().__init__(stream)
        self.tracker: _BaseProgressTracker | None = None

    def emit(self, record: logging.LogRecord) -> None:
        tracker = self.tracker
        if tracker is not None and tracker.enabled and tracker.is_tty:
            with tracker._lock:
                tracker.clear_tty_unlocked()
                super().emit(record)
                if not tracker._finished:
                    tracker.draw_tty_unlocked()
        else:
            super().emit(record)


@contextmanager
def scan_phase(
    log_handler: ProgressAwareHandler,
    label: str,
    cfg: dict,
    total: int | None = None,
):
    """Manage the lifecycle of a ScanProgressTracker attached to log_handler."""
    tracker = ScanProgressTracker(
        label=label,
        total=total,
        enabled=cfg["show_progress"],
        log_interval=cfg["progress_interval"],
    )
    log_handler.tracker = tracker
    tracker.start("scan-progress")
    try:
        yield tracker
    finally:
        tracker.finish()
        log_handler.tracker = None


def setup_logging() -> ProgressAwareHandler:
    handler = ProgressAwareHandler(sys.stderr)
    handler.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%H:%M:%S")
    )
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    logger.addHandler(handler)
    logger.propagate = False
    return handler


def hex_to_base64(hex_digest: str) -> str:
    """Convert a 64-character hex SHA-256 string to the Base64 format S3 expects."""
    return base64.b64encode(bytes.fromhex(hex_digest)).decode("ascii")


def base64_to_hex(
    b64_digest: str | None, checksum_type: str | None = None
) -> str | None:
    """Convert S3 Base64 ChecksumSHA256 to 64-char lowercase hex, ignoring composite digests."""
    if not b64_digest:
        return None
    text = b64_digest.strip()
    if checksum_type == "COMPOSITE" or "-" in text:
        return None
    try:
        raw = base64.b64decode(text, validate=True)
        return raw.hex() if len(raw) == 32 else None
    except (ValueError, binascii.Error):
        return None


def compute_bytes_sha256_b64(data: bytes) -> str:
    """Compute Base64 SHA-256 for an in-memory byte buffer (e.g. .rclonelink target)."""
    return base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")


def compute_file_sha256_b64(file_path: Path) -> str:
    """Compute a file's SHA-256 digest and return it Base64-encoded."""
    digest = hashlib.sha256()
    with file_path.open("rb") as fh:
        while chunk := fh.read(HASH_CHUNK_BYTES):
            digest.update(chunk)
    return base64.b64encode(digest.digest()).decode("ascii")


def is_within(path: Path, parent: Path) -> bool:
    """Return True if path is equal to or inside parent (lexically)."""
    try:
        path.relative_to(parent)
        return True
    except ValueError:
        return False


def canonicalize_lexical_path(path: Path) -> Path:
    """Resolve parent directories without dereferencing a symlink leaf."""
    if path.parent == path:
        return path.resolve()
    return path.parent.resolve() / path.name


def build_scope_roots(local_root: Path, include_paths: list[str]) -> list[Path]:
    """Resolve configured directory subtree paths (skipping files and out-of-root paths)."""
    if not include_paths:
        return [local_root]

    roots: list[Path] = []
    for raw in include_paths:
        stripped = raw.strip("/")
        if not stripped:
            roots.append(local_root)
            continue
        candidate = canonicalize_lexical_path(local_root / Path(stripped))
        if not is_within(candidate, local_root):
            logger.warning("Ignoring include path outside local_root: %s", raw)
            continue
        if not os.path.lexists(candidate):
            logger.warning("Configured include path does not exist: %s", candidate)
            continue
        if candidate.is_symlink() or not candidate.is_dir():
            logger.warning(
                "Ignoring non-directory --subpath (only directories are supported): %s",
                raw,
            )
            continue
        roots.append(candidate)
    return roots


def compute_dir_prefixes(
    local_root: Path, scope_roots: list[Path], s3_prefix: str
) -> list[str]:
    """Return deduplicated normalized S3 directory prefixes ([''] = full bucket)."""
    prefix_base = s3_prefix.strip("/")
    raw_dirs = {
        prefix_base
        if root == local_root
        else build_s3_key(local_root, root, s3_prefix, is_symlink=False)
        for root in scope_roots
    }
    if "" in raw_dirs:
        return [""]
    dir_prefixes: list[str] = []
    for cand in sorted(raw_dirs, key=lambda p: (p.count("/"), p)):
        if not any(is_prefix_within(cand, kept) for kept in dir_prefixes):
            dir_prefixes.append(cand)
    return sorted(dir_prefixes)


def _record_ancestor_manifests(
    local_root: Path,
    scope_roots: list[Path],
    sums_filename: str,
    discovered_sums_files: set[Path],
) -> None:
    """Check ancestor directories between each --subpath root and local_root for sha256sums."""
    checked_dirs: set[Path] = set()
    for root in scope_roots:
        if root == local_root:
            continue
        current = root.parent
        while is_within(current, local_root):
            if current in checked_dirs:
                break
            checked_dirs.add(current)
            candidate = current / sums_filename
            if candidate.is_file():
                discovered_sums_files.add(candidate)
            if current == local_root:
                break
            current = current.parent


def load_sha256_manifest(
    local_root: Path,
    scope_roots: list[Path],
    sums_files: list[Path],
    collected_files: set[Path],
    log_handler: ProgressAwareHandler,
    cfg: dict,
) -> tuple[dict[Path, str], int]:
    """
    Parse discovered sha256sums manifests and verify entries against the in-memory
    collected_files set, falling back to filesystem stat checks only for misses or
    parent-traversal entries. Returns ({file_path: base64_sha256}, missing_count).
    """
    if not sums_files:
        return {}, 0

    manifest: dict[Path, str] = {}
    missing_count = 0
    stat_fallbacks = 0
    resolved_parents: dict[Path, Path] = {}

    def _status_text() -> str:
        base = f"{len(manifest):,} entries | {missing_count} missing"
        return f"{base} | {stat_fallbacks} stat" if stat_fallbacks else base

    with scan_phase(
        log_handler, "Reading manifests", cfg, total=len(sums_files)
    ) as read_progress:
        for idx, sums_file in enumerate(sums_files, start=1):
            base_dir = sums_file.parent
            rel_sums = sums_file.relative_to(local_root).as_posix()
            sums_inside_scope = any(is_within(sums_file, r) for r in scope_roots)

            read_progress.update(current=idx - 1, status=_status_text(), path=rel_sums)

            try:
                lines = sums_file.read_text(encoding="utf-8", errors="replace").splitlines()
            except OSError as exc:
                logger.warning("Could not read %s: %s", sums_file, exc)
                read_progress.update(current=idx, status=_status_text(), path=rel_sums)
                continue

            for line_no, raw_line in enumerate(lines, start=1):
                line = raw_line.rstrip("\r\n")
                if not line.strip() or line.lstrip().startswith("#"):
                    continue

                match = SHA256SUMS_RE.match(line)
                if not match:
                    logger.warning(
                        "Malformed line %d in %s: %s", line_no, sums_file, raw_line
                    )
                    continue

                hex_digest, rel_entry = match.groups()
                rel_path = Path(rel_entry)
                raw_candidate = base_dir / rel_path
                lexical_target = (
                    Path(os.path.normpath(str(raw_candidate)))
                    if ".." not in rel_path.parts
                    else None
                )

                if lexical_target is not None and lexical_target in collected_files:
                    manifest[lexical_target] = hex_to_base64(hex_digest)
                else:
                    if raw_candidate.parent == raw_candidate:
                        target_file = raw_candidate.resolve()
                    else:
                        parent_dir = raw_candidate.parent
                        resolved_parent = resolved_parents.get(parent_dir)
                        if resolved_parent is None:
                            resolved_parent = parent_dir.resolve()
                            resolved_parents[parent_dir] = resolved_parent
                        target_file = resolved_parent / raw_candidate.name

                    if not is_within(target_file, local_root):
                        logger.warning(
                            "Skipping entry pointing outside local_root in %s: %s",
                            sums_file,
                            rel_entry,
                        )
                        continue

                    if target_file in collected_files:
                        manifest[target_file] = hex_to_base64(hex_digest)
                    else:
                        in_sync_scope = any(
                            is_within(target_file, r) for r in scope_roots
                        )
                        if not in_sync_scope and not sums_inside_scope:
                            continue

                        stat_fallbacks += 1
                        if not target_file.is_file():
                            logger.error(
                                "Missing file referenced in %s: %s",
                                rel_sums,
                                rel_entry,
                            )
                            missing_count += 1
                            continue

                        manifest[target_file] = hex_to_base64(hex_digest)

                if line_no % 250 == 0:
                    read_progress.update(status=_status_text(), path=rel_sums)

            read_progress.update(current=idx, status=_status_text(), path=rel_sums)

    return manifest, missing_count


def build_s3_key(
    local_root: Path,
    file_path: Path,
    s3_prefix: str,
    is_symlink: bool = False,
    rclonelink_suffix: str = ".rclonelink",
) -> str:
    """Build the destination S3 object key using POSIX forward slashes."""
    rel_key = file_path.relative_to(local_root).as_posix()
    if is_symlink and rclonelink_suffix:
        rel_key = f"{rel_key}{rclonelink_suffix}"
    prefix = s3_prefix.strip("/")
    return f"{prefix}/{rel_key}" if prefix else rel_key


def _is_excluded(rel_posix: str, name: str, exclude_patterns: list[str]) -> bool:
    return any(
        fnmatch.fnmatch(rel_posix, pat) or fnmatch.fnmatch(name, pat)
        for pat in exclude_patterns
    )


def _make_symlink_item(
    local_root: Path, link_path: Path, link_stat: os.stat_result, cfg: dict
) -> SyncItem | None:
    """Read a symlink target and construct a .rclonelink SyncItem."""
    try:
        target_bytes = os.fsencode(os.readlink(link_path))
    except OSError as exc:
        logger.warning("Cannot read symlink %s: %s", link_path, exc)
        return None

    return SyncItem(
        local_path=link_path,
        s3_key=build_s3_key(
            local_root,
            link_path,
            cfg["s3_prefix"],
            is_symlink=True,
            rclonelink_suffix=cfg["rclonelink_suffix"],
        ),
        size=len(target_bytes),
        norm_mtime=normalize_mtime(link_stat.st_mtime, cfg["mtime_precision"]),
        is_symlink=True,
        link_target_bytes=target_bytes,
    )


def _make_regular_item(
    local_root: Path, file_path: Path, file_stat: os.stat_result, cfg: dict
) -> SyncItem:
    return SyncItem(
        local_path=file_path,
        s3_key=build_s3_key(local_root, file_path, cfg["s3_prefix"], is_symlink=False),
        size=file_stat.st_size,
        norm_mtime=normalize_mtime(file_stat.st_mtime, cfg["mtime_precision"]),
    )


def collect_items_to_sync(
    local_root: Path,
    scope_roots: list[Path],
    cfg: dict,
    progress: ScanProgressTracker | None = None,
) -> tuple[list[SyncItem], list[Path], set[Path]]:
    """
    Walk directory scope_roots once and gather:
    - sorted SyncItems (regular files and .rclonelink symlink stubs)
    - sorted sha256sums manifest paths (including ancestor manifests for --subpath runs)
    - collected_files set of regular file Paths for zero-stat manifest verification
    """
    exclude_patterns = cfg["exclude_patterns"]
    sums_filename = cfg["sha256sums_filename"]
    dirindex_prefix = cfg["dirindex_prefix"] if cfg["generate_dirindex"] else ""

    items_by_key: dict[str, SyncItem] = {}
    collected_files: set[Path] = set()
    discovered_sums_files: set[Path] = set()
    visited_dirs: set[tuple[int, int]] = set()
    dir_stack: list[Path] = []
    dirs_scanned = 0
    file_count = 0
    symlink_count = 0
    total_bytes = 0

    _record_ancestor_manifests(
        local_root, scope_roots, sums_filename, discovered_sums_files
    )

    def _status_text() -> str:
        return (
            f"{dirs_scanned:,} dir(s) | {file_count:,} file(s) | "
            f"{symlink_count:,} link(s) | {len(discovered_sums_files):,} manifest(s) | "
            f"{format_bytes(total_bytes)}"
        )

    def _register_entry(entry_path: Path, lstat_res: os.stat_result) -> None:
        nonlocal file_count, symlink_count, total_bytes
        mode = lstat_res.st_mode

        dest_key = build_s3_key(local_root, entry_path, cfg["s3_prefix"], is_symlink=False)
        if dirindex_prefix and is_under_dirindex(dest_key, dirindex_prefix):
            return

        if entry_path.name == sums_filename:
            if stat.S_ISREG(mode):
                discovered_sums_files.add(entry_path)
            elif stat.S_ISLNK(mode):
                try:
                    if stat.S_ISREG(os.stat(entry_path).st_mode):
                        discovered_sums_files.add(entry_path)
                except OSError:
                    pass

        rel_posix = entry_path.relative_to(local_root).as_posix()
        if _is_excluded(rel_posix, entry_path.name, exclude_patterns):
            return

        if stat.S_ISLNK(mode):
            item = _make_symlink_item(local_root, entry_path, lstat_res, cfg)
            if item and item.s3_key not in items_by_key:
                items_by_key[item.s3_key] = item
                symlink_count += 1
                total_bytes += item.size
        elif stat.S_ISDIR(mode):
            dir_id = (lstat_res.st_dev, lstat_res.st_ino)
            if dir_id not in visited_dirs:
                visited_dirs.add(dir_id)
                dir_stack.append(entry_path)
        elif stat.S_ISREG(mode):
            item = _make_regular_item(local_root, entry_path, lstat_res, cfg)
            if item.s3_key not in items_by_key:
                items_by_key[item.s3_key] = item
                collected_files.add(item.local_path)
                file_count += 1
                total_bytes += item.size

    for root in scope_roots:
        dest_key = build_s3_key(local_root, root, cfg["s3_prefix"], is_symlink=False)
        if dirindex_prefix and is_under_dirindex(dest_key, dirindex_prefix):
            logger.warning("Skipping scope root inside %s: %s", dirindex_prefix, root)
            continue
        try:
            root_lstat = os.lstat(root)
        except OSError as exc:
            logger.warning("Cannot stat scope root %s: %s", root, exc)
            continue
        dir_id = (root_lstat.st_dev, root_lstat.st_ino)
        if dir_id not in visited_dirs:
            visited_dirs.add(dir_id)
            dir_stack.append(root)

    while dir_stack:
        current_dir = dir_stack.pop()
        dirs_scanned += 1
        rel_dir = current_dir.relative_to(local_root).as_posix()
        try:
            with os.scandir(current_dir) as it:
                entries = sorted(it, key=lambda e: e.name)
        except OSError as exc:
            logger.warning("Cannot list directory %s: %s", current_dir, exc)
            continue

        for entry_idx, entry in enumerate(entries, start=1):
            entry_path = current_dir / entry.name
            try:
                lstat_res = entry.stat(follow_symlinks=False)
            except OSError as exc:
                logger.warning("Cannot stat %s: %s", entry_path, exc)
                continue
            _register_entry(entry_path, lstat_res)

            if progress is not None and entry_idx % 256 == 0:
                progress.update(status=_status_text(), path=rel_dir)

        if progress is not None:
            progress.update(status=_status_text(), path=rel_dir)

    if progress is not None:
        progress.update(status=_status_text())

    sorted_items = sorted(items_by_key.values(), key=lambda i: i.s3_key)
    # Shallowest-first so deeper sha256sums override parent manifests on overlap
    sorted_sums = sorted(discovered_sums_files, key=lambda p: (len(p.parts), p))
    return sorted_items, sorted_sums, collected_files


def create_s3_client(cfg: dict):
    """Create a thread-safe S3 client tuned for OVHcloud Object Storage."""
    boto_cfg = Config(
        signature_version="s3v4",
        max_pool_connections=int(cfg["max_workers"]) + 4,
        retries={"max_attempts": 3, "mode": "standard"},
        request_checksum_calculation="when_required",
        response_checksum_validation="when_required",
    )
    return boto3.client(
        "s3",
        endpoint_url=cfg["endpoint_url"],
        region_name=cfg["region_name"],
        aws_access_key_id=cfg.get("aws_access_key_id"),
        aws_secret_access_key=cfg.get("aws_secret_access_key"),
        config=boto_cfg,
    )


def build_remote_index(
    s3_client,
    bucket: str,
    dir_prefixes: list[str],
    log_handler: ProgressAwareHandler,
    cfg: dict,
) -> dict[str, dict] | None:
    """Pre-index remote object sizes and ETags via ListObjectsV2 (excluding shadow _dirindex)."""
    dirindex_prefix = cfg["dirindex_prefix"] if cfg["generate_dirindex"] else ""
    index: dict[str, dict] = {}
    paginator = s3_client.get_paginator("list_objects_v2")
    pages = 0
    list_start = time.monotonic()

    def _list_status() -> str:
        elapsed = time.monotonic() - list_start
        rate = (len(index) / elapsed) if elapsed > 0 else 0.0
        return f"{pages} page(s) | {len(index):,} obj(s) | {rate:,.0f} obj/s"

    list_err: Exception | None = None
    with scan_phase(log_handler, "Listing S3", cfg) as list_progress:
        try:
            for dprefix in dir_prefixes:
                list_prefix = f"{dprefix}/" if dprefix else ""
                for page in paginator.paginate(Bucket=bucket, Prefix=list_prefix):
                    pages += 1
                    contents = page.get("Contents", [])
                    for obj in contents:
                        key = obj["Key"]
                        if dirindex_prefix and is_under_dirindex(key, dirindex_prefix):
                            continue
                        index[key] = {
                            "Size": obj["Size"],
                            "ETag": obj.get("ETag", "").strip('"'),
                        }
                    last_path = ""
                    if contents:
                        parent = posixpath.dirname(contents[-1]["Key"])
                        last_path = f"{parent}/" if parent else contents[-1]["Key"]
                    list_progress.update(status=_list_status(), path=last_path)
            list_progress.update(status=_list_status())
        except (ClientError, BotoCoreError) as exc:
            list_err = exc

    if list_err is not None:
        logger.warning(
            "ListObjectsV2 unavailable (%s); falling back to per-file HeadObject checks.",
            list_err,
        )
        return None
    return index


def _is_valid_dirindex(data: object) -> bool:
    return (
        isinstance(data, dict)
        and data.get("version") == DIRINDEX_VERSION
        and isinstance(data.get("files"), dict)
        and isinstance(data.get("symlinks"), dict)
        and isinstance(data.get("dirs"), dict)
    )


def _fetch_one_dirindex(
    s3_client,
    bucket: str,
    key: str,
    dirindex_prefix: str,
    ignore_missing: bool = False,
) -> tuple[str | None, dict | None, bytes | None]:
    dpath = dirindex_key_to_dir(key, dirindex_prefix)
    if dpath is None:
        return None, None, None
    try:
        raw = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
        data = json.loads(raw.decode("utf-8"))
        if not _is_valid_dirindex(data):
            logger.warning("Ignoring invalid/outdated dirindex %s; will rebuild.", key)
            return dpath, None, None
        return dpath, data, raw
    except ClientError as exc:
        code, _ = _extract_s3_error(exc)
        if ignore_missing and code in ("404", "NoSuchKey", "NotFound"):
            return dpath, None, None
        logger.warning(
            "Failed to fetch dirindex %s (%s); falling back to HEAD where needed.",
            key,
            code,
        )
        return dpath, None, None
    except (BotoCoreError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        logger.warning("Failed to read dirindex %s (%s); will rebuild.", key, exc)
        return dpath, None, None


def load_remote_dirindexes(
    s3_client,
    bucket: str,
    dir_prefixes: list[str],
    log_handler: ProgressAwareHandler,
    cfg: dict,
) -> tuple[dict[str, dict], dict[str, bytes], set[str]]:
    """
    List and download shadow _dirindex/.../dirindex.json objects strictly for dir_prefixes
    plus ancestor dirs. Returns (dirindexes_by_dir, raw_bytes_by_dir, listed_dirindex_keys).
    """
    clean_root = cfg["dirindex_prefix"].strip("/")
    paginator = s3_client.get_paginator("list_objects_v2")
    listed_keys: set[str] = set()

    with scan_phase(log_handler, "Listing dirindex", cfg) as list_progress:
        pages = 0
        try:
            for dprefix in dir_prefixes:
                list_prefix = f"{clean_root}/{dprefix}/" if dprefix else f"{clean_root}/"
                for page in paginator.paginate(Bucket=bucket, Prefix=list_prefix):
                    pages += 1
                    for obj in page.get("Contents", []):
                        key = obj["Key"]
                        if dirindex_key_to_dir(key, clean_root) is not None:
                            listed_keys.add(key)
                    list_progress.update(
                        status=f"{pages} page(s) | {len(listed_keys):,} index(es)",
                        path=list_prefix,
                    )
        except (ClientError, BotoCoreError) as exc:
            logger.warning(
                "Could not list %s/ (%s); falling back to HEAD checks.",
                clean_root,
                exc,
            )

    ancestor_keys = {
        dir_to_dirindex_key(d, clean_root)
        for d in _ancestor_dirs_for_scopes(dir_prefixes)
    }
    fetch_jobs = [(k, False) for k in sorted(listed_keys)]
    fetch_jobs.extend((k, True) for k in sorted(ancestor_keys - listed_keys))

    dirindexes: dict[str, dict] = {}
    raw_bytes_by_dir: dict[str, bytes] = {}
    if not fetch_jobs:
        return dirindexes, raw_bytes_by_dir, listed_keys

    with scan_phase(
        log_handler, "Loading dirindex", cfg, total=len(fetch_jobs)
    ) as load_progress:
        completed = 0
        with ThreadPoolExecutor(max_workers=cfg["max_workers"]) as pool:
            futures = {
                pool.submit(
                    _fetch_one_dirindex, s3_client, bucket, key, clean_root, ignore_404
                ): key
                for key, ignore_404 in fetch_jobs
            }
            for fut in as_completed(futures):
                completed += 1
                dpath, data, raw = fut.result()
                if dpath is not None and data is not None and raw is not None:
                    dirindexes[dpath] = data
                    raw_bytes_by_dir[dpath] = raw
                load_progress.update(
                    current=completed,
                    status=f"{len(dirindexes):,} loaded",
                    path=futures[fut],
                )

    return dirindexes, raw_bytes_by_dir, listed_keys


def make_dirindex_entry(
    size: int,
    norm_mtime: str,
    precision: int,
    sha256_hex: str | None,
    etag: str | None,
    content_type: str | None,
    cache_control: str | None,
    link_target: str | None = None,
    has_s3_checksum: bool = True,
) -> dict:
    """Build a compact file or symlink metadata entry for dirindex.json."""
    entry: dict = {
        "size": int(size),
        "mtime": _mtime_json_value(norm_mtime, precision),
        "sha256": sha256_hex.lower() if sha256_hex else None,
        "etag": etag.strip('"') if etag else None,
        "content_type": content_type,
        "cache_control": cache_control,
    }
    if link_target is not None:
        entry["target"] = link_target
    if not has_s3_checksum:
        entry["has_s3_checksum"] = False
    return entry


def check_item_via_dirindex(
    item: SyncItem,
    remote_index: dict[str, dict] | None,
    dirindexes: dict[str, dict],
    expected_content_type: str | None,
    expected_cache_control: str | None,
    expected_b64_sha256: str | None,
    cfg: dict,
) -> tuple[str, dict | None]:
    """
    Fast pre-check using ListObjectsV2 + loaded dirindex.json before any HEAD call.
    Returns ('skip', entry) | ('upload', None) | ('fallback_head', None).
    """
    if remote_index is None:
        return "fallback_head", None

    remote_obj = remote_index.get(item.s3_key)
    if remote_obj is None:
        return "upload", None

    dindex = dirindexes.get(posixpath.dirname(item.s3_key))
    if dindex is None:
        return "fallback_head", None

    base = posixpath.basename(item.s3_key)
    rclonelink_suffix = cfg["rclonelink_suffix"]
    if item.is_symlink:
        link_name = (
            base[: -len(rclonelink_suffix)]
            if rclonelink_suffix and base.endswith(rclonelink_suffix)
            else base
        )
        entry = dindex.get("symlinks", {}).get(link_name)
    else:
        entry = dindex.get("files", {}).get(base)

    if not isinstance(entry, dict):
        return "fallback_head", None

    cached_etag = entry.get("etag")
    if not cached_etag or cached_etag != remote_obj.get("ETag"):
        return "fallback_head", None

    if entry.get("size") != item.size or remote_obj["Size"] != item.size:
        return "upload", None

    if expected_content_type is not None and entry.get("content_type") != expected_content_type:
        return "upload", None

    if expected_cache_control is not None and entry.get("cache_control") != expected_cache_control:
        return "upload", None

    if cfg["preserve_mtime"]:
        cached_mtime = parse_remote_mtime(
            None if entry.get("mtime") is None else str(entry.get("mtime")),
            cfg["mtime_precision"],
        )
        if cached_mtime is None or cached_mtime != item.norm_mtime:
            return "upload", None

    if item.is_symlink and entry.get("target") != _decode_link_target(item.link_target_bytes):
        return "upload", None

    cached_sha = entry.get("sha256")
    if not cached_sha:
        return "fallback_head", None

    if not entry.get("has_s3_checksum", True):
        return "upload", None

    if expected_b64_sha256 is not None:
        expected_hex = base64_to_hex(expected_b64_sha256)
        if expected_hex is not None and cached_sha.lower() != expected_hex:
            return "upload", None

    return "skip", entry


def is_remote_unchanged(
    s3_client,
    bucket: str,
    item: SyncItem,
    expected_content_type: str | None,
    expected_cache_control: str | None,
    preset_b64_sha256: str | None,
    remote_index: dict[str, dict] | None,
    cfg: dict,
) -> tuple[bool, str | None, dict | None]:
    """
    Check if the remote object matches local size, HTTP headers, mtime metadata,
    and native x-amz-checksum-sha256.
    Returns (is_unchanged, resolved_b64_sha256, dirindex_entry_or_none).
    """
    if remote_index is not None:
        entry = remote_index.get(item.s3_key)
        if entry is None or entry["Size"] != item.size:
            return False, preset_b64_sha256, None

    try:
        head = s3_client.head_object(
            Bucket=bucket, Key=item.s3_key, ChecksumMode="ENABLED"
        )
    except ClientError as exc:
        code, message = _extract_s3_error(exc)
        if code not in ("404", "NoSuchKey", "NotFound"):
            logger.warning(
                "HeadObject failed for %s ([%s] %s); will attempt upload.",
                item.s3_key,
                code,
                message,
            )
        return False, preset_b64_sha256, None
    except BotoCoreError as exc:
        logger.warning(
            "HeadObject error for %s (%s); will attempt upload.", item.s3_key, exc
        )
        return False, preset_b64_sha256, None

    if head.get("ContentLength") != item.size:
        return False, preset_b64_sha256, None

    if expected_content_type and head.get("ContentType") != expected_content_type:
        return False, preset_b64_sha256, None

    if expected_cache_control and head.get("CacheControl") != expected_cache_control:
        return False, preset_b64_sha256, None

    metadata = {k.lower(): v for k, v in head.get("Metadata", {}).items()}
    remote_mtime = parse_remote_mtime(
        metadata.get(cfg["mtime_metadata_key"].lower()), cfg["mtime_precision"]
    )
    if cfg["preserve_mtime"] and (
        remote_mtime is None or remote_mtime != item.norm_mtime
    ):
        return False, preset_b64_sha256, None

    if item.is_symlink and item.link_target_bytes is not None:
        expected_b64 = compute_bytes_sha256_b64(item.link_target_bytes)
    else:
        expected_b64 = preset_b64_sha256 or compute_file_sha256_b64(item.local_path)

    remote_sha256 = head.get("ChecksumSHA256")
    if not remote_sha256 or remote_sha256 != expected_b64:
        return False, expected_b64, None

    remote_checksum_hex = base64_to_hex(remote_sha256, head.get("ChecksumType"))
    head_entry = make_dirindex_entry(
        size=item.size,
        norm_mtime=remote_mtime if remote_mtime is not None else item.norm_mtime,
        precision=cfg["mtime_precision"],
        sha256_hex=remote_checksum_hex or base64_to_hex(expected_b64),
        etag=head.get("ETag", "").strip('"') or None,
        content_type=head.get("ContentType"),
        cache_control=head.get("CacheControl"),
        link_target=_decode_link_target(item.link_target_bytes) if item.is_symlink else None,
        has_s3_checksum=remote_checksum_hex is not None,
    )
    return True, expected_b64, head_entry


def _open_item_stream(item: SyncItem):
    if item.is_symlink:
        return io.BytesIO(item.link_target_bytes or b"")
    return item.local_path.open("rb")


def _perform_upload_attempt(
    s3_client,
    bucket: str,
    item: SyncItem,
    resolved_b64_sha256: str | None,
    acl: str | None,
    content_type: str | None,
    cache_control: str | None,
    metadata: dict[str, str] | None,
    progress: ProgressTracker,
    want_dirindex_entry: bool = False,
) -> tuple[int, str | None, str | None, bool]:
    """Execute a single PutObject upload; return (high_water_bytes, etag, sha256_hex, has_s3_checksum)."""
    put_kwargs: dict = {"Bucket": bucket, "Key": item.s3_key}
    if acl:
        put_kwargs["ACL"] = acl
    if content_type:
        put_kwargs["ContentType"] = content_type
    if cache_control:
        put_kwargs["CacheControl"] = cache_control
    if metadata:
        put_kwargs["Metadata"] = metadata
    if resolved_b64_sha256:
        put_kwargs["ChecksumSHA256"] = resolved_b64_sha256
    else:
        put_kwargs["ChecksumAlgorithm"] = "SHA256"

    need_stream_hash = want_dirindex_entry and resolved_b64_sha256 is None
    high_water_bytes = 0
    with _open_item_stream(item) as raw_fh:
        reader = _ProgressFileReader(
            raw_fh, progress, track_upload=True, compute_sha256=need_stream_hash
        )
        put_kwargs["Body"] = reader
        try:
            resp = s3_client.put_object(**put_kwargs)
        finally:
            high_water_bytes = reader.high_water_bytes

    etag = resp.get("ETag", "").strip('"') or None
    resp_sha_hex = base64_to_hex(resp.get("ChecksumSHA256"), resp.get("ChecksumType"))
    known_sha_hex = (
        resp_sha_hex
        or base64_to_hex(resolved_b64_sha256)
        or (reader.sha256_hex(item.size) if need_stream_hash else None)
    )
    return high_water_bytes, etag, known_sha_hex, bool(resp_sha_hex or resolved_b64_sha256)


def sync_one_item(
    s3_client,
    bucket: str,
    item: SyncItem,
    preset_b64_sha256: str | None,
    remote_index: dict[str, dict] | None,
    dirindexes: dict[str, dict],
    cfg: dict,
    progress: ProgressTracker,
) -> tuple[str, str, dict | None, bool, bool]:
    """
    Sync a single file or .rclonelink stub.
    Returns (status: 'uploaded'|'skipped'|'rejected', s3_key, verified_entry, used_head, dirindex_skipped).
    """
    if item.size > SINGLE_PUT_MAX_BYTES:
        logger.error(
            "Skipping %s (%s): exceeds 5 GiB single PutObject limit.",
            item.local_path,
            format_bytes(item.size),
        )
        progress.finish_file("rejected", item.size)
        return "rejected", item.s3_key, None, False, False

    content_type = detect_content_type(item) if cfg["set_content_type"] else None
    cache_control = detect_cache_control(item, cfg) if cfg["set_cache_control"] else None
    acl = cfg["acl"] or None
    want_dirindex = cfg["generate_dirindex"]
    precision = cfg["mtime_precision"]

    if item.is_symlink and item.link_target_bytes is not None:
        resolved_b64: str | None = compute_bytes_sha256_b64(item.link_target_bytes)
    else:
        resolved_b64 = preset_b64_sha256

    used_head = False
    if cfg["incremental"]:
        skip_head = False
        if want_dirindex and remote_index is not None:
            decision, cached_entry = check_item_via_dirindex(
                item=item,
                remote_index=remote_index,
                dirindexes=dirindexes,
                expected_content_type=content_type,
                expected_cache_control=cache_control,
                expected_b64_sha256=resolved_b64,
                cfg=cfg,
            )
            if decision == "skip":
                progress.finish_file("skipped", item.size)
                return "skipped", item.s3_key, cached_entry, False, True
            if decision == "upload":
                skip_head = True

        if not skip_head:
            used_head = True
            unchanged, resolved_b64, head_entry = is_remote_unchanged(
                s3_client=s3_client,
                bucket=bucket,
                item=item,
                expected_content_type=content_type,
                expected_cache_control=cache_control,
                preset_b64_sha256=resolved_b64,
                remote_index=remote_index,
                cfg=cfg,
            )
            if unchanged:
                progress.finish_file("skipped", item.size)
                return "skipped", item.s3_key, head_entry, True, False

    source_label = (
        "rclonelink"
        if item.is_symlink
        else ("sha256sums" if preset_b64_sha256 else "sdk-computed")
    )

    if cfg["dry_run"]:
        if cfg["show_uploaded"]:
            target_info = (
                f" -> {_decode_link_target(item.link_target_bytes)}"
                if item.is_symlink and item.link_target_bytes is not None
                else ""
            )
            logger.info(
                "[DRY-RUN] Upload %s%s -> s3://%s/%s (%s, type=%s, acl=%s)",
                item.local_path,
                target_info,
                bucket,
                item.s3_key,
                source_label,
                content_type or "default",
                acl or "none",
            )
        preview_entry = (
            make_dirindex_entry(
                size=item.size,
                norm_mtime=item.norm_mtime,
                precision=precision,
                sha256_hex=base64_to_hex(resolved_b64),
                etag="DRYRUN",
                content_type=content_type,
                cache_control=cache_control,
                link_target=_decode_link_target(item.link_target_bytes) if item.is_symlink else None,
            )
            if want_dirindex
            else None
        )
        progress.record_bytes(item.size, is_upload=False)
        progress.finish_file("uploaded", 0)
        return "uploaded", item.s3_key, preview_entry, used_head, False

    metadata = (
        {cfg["mtime_metadata_key"].lower(): item.norm_mtime}
        if cfg["preserve_mtime"]
        else None
    )
    try:
        high_water_bytes, etag, sha256_hex, has_s3_checksum = _perform_upload_attempt(
            s3_client=s3_client,
            bucket=bucket,
            item=item,
            resolved_b64_sha256=resolved_b64,
            acl=acl,
            content_type=content_type,
            cache_control=cache_control,
            metadata=metadata,
            progress=progress,
            want_dirindex_entry=want_dirindex,
        )
    except ClientError as exc:
        code, message = _extract_s3_error(exc)
        if code in CHECKSUM_ERROR_CODES:
            digest_origin = (
                cfg["sha256sums_filename"]
                if (not item.is_symlink and preset_b64_sha256)
                else "local content"
            )
            logger.error(
                "Upload rejected (checksum mismatch vs %s) for %s -> %s: [%s] %s",
                digest_origin,
                item.local_path,
                item.s3_key,
                code,
                message,
            )
        else:
            logger.warning(
                "Upload rejected for %s -> %s: [%s] %s",
                item.local_path,
                item.s3_key,
                code,
                message,
            )
        progress.finish_file("rejected", item.size)
        return "rejected", item.s3_key, None, used_head, False
    except (BotoCoreError, OSError) as exc:
        logger.warning("Upload failed for %s -> %s: %s", item.local_path, item.s3_key, exc)
        progress.finish_file("rejected", item.size)
        return "rejected", item.s3_key, None, used_head, False

    verified_entry = (
        make_dirindex_entry(
            size=item.size,
            norm_mtime=item.norm_mtime,
            precision=precision,
            sha256_hex=sha256_hex,
            etag=etag,
            content_type=content_type,
            cache_control=cache_control,
            link_target=_decode_link_target(item.link_target_bytes) if item.is_symlink else None,
            has_s3_checksum=has_s3_checksum,
        )
        if want_dirindex
        else None
    )

    if cfg["show_uploaded"]:
        logger.info("Uploaded (%s): %s", source_label, item.s3_key)
    progress.finish_file("uploaded", max(0, item.size - high_water_bytes))
    return "uploaded", item.s3_key, verified_entry, used_head, False


def _delete_keys_batched(
    s3_client,
    bucket: str,
    keys: list[str],
    dry_run: bool,
    label: str,
) -> tuple[int, int, set[str]]:
    """Delete S3 keys in batches of 1,000; return (deleted_count, failed_count, deleted_keys)."""
    if not keys:
        return 0, 0, set()

    if dry_run:
        for key in keys:
            logger.info("[DRY-RUN] Delete %s s3://%s/%s", label, bucket, key)
        return len(keys), 0, set(keys)

    deleted = 0
    failed = 0
    deleted_keys: set[str] = set()

    for offset in range(0, len(keys), DELETE_BATCH_SIZE):
        batch = keys[offset : offset + DELETE_BATCH_SIZE]
        try:
            response = s3_client.delete_objects(
                Bucket=bucket,
                Delete={"Objects": [{"Key": key} for key in batch], "Quiet": False},
            )
            for item in response.get("Deleted", []):
                deleted += 1
                key = item.get("Key")
                if key:
                    deleted_keys.add(key)
                logger.info("Deleted %s: %s", label, key)

            for err in response.get("Errors", []):
                failed += 1
                logger.warning(
                    "Failed to delete %s %s: [%s] %s",
                    label,
                    err.get("Key"),
                    err.get("Code"),
                    err.get("Message"),
                )
        except ClientError as exc:
            code, message = _extract_s3_error(exc)
            failed += len(batch)
            logger.warning(
                "Batch delete failed for %d %s object(s): [%s] %s",
                len(batch),
                label,
                code,
                message,
            )
        except BotoCoreError as exc:
            failed += len(batch)
            logger.warning(
                "Batch delete error for %d %s object(s): %s", len(batch), label, exc
            )

    return deleted, failed, deleted_keys


def delete_stale_objects(
    s3_client,
    bucket: str,
    expected_keys: set[str],
    remote_index: dict[str, dict],
    dry_run: bool,
    delete_index_html: bool = False,
) -> tuple[int, int, set[str]]:
    """Delete remote objects not in expected_keys, preserving index.html files by default."""
    all_stale = sorted(key for key in remote_index if key not in expected_keys)
    stale_keys = [
        k for k in all_stale if delete_index_html or posixpath.basename(k) != "index.html"
    ]
    preserved_count = len(all_stale) - len(stale_keys)
    if preserved_count:
        logger.info(
            "Skipping deletion of %d protected index.html object(s).", preserved_count
        )
    return _delete_keys_batched(s3_client, bucket, stale_keys, dry_run, "stale")


def _compute_dir_mtime(
    files: dict[str, dict],
    symlinks: dict[str, dict],
    dirs: dict[str, dict],
    precision: int,
) -> int | float:
    mtimes: list[float] = []
    for coll in (files.values(), symlinks.values(), dirs.values()):
        for entry in coll:
            val = entry.get("mtime")
            if val is None:
                continue
            try:
                num = float(val)
                if math.isfinite(num):
                    mtimes.append(num)
            except (TypeError, ValueError):
                continue
    if not mtimes:
        return 0 if precision <= 0 else 0.0
    max_val = max(mtimes)
    return int(round(max_val)) if precision <= 0 else round(max_val, precision)


def rebuild_dirindexes(
    old_dirindexes: dict[str, dict],
    dir_prefixes: list[str],
    verified_entries: dict[str, dict],
    failed_keys: set[str],
    deleted_keys: set[str],
    remote_index: dict[str, dict] | None,
    cfg: dict,
) -> tuple[dict[str, dict], set[str]]:
    """
    Assemble canonical dirindex.json payloads from verified remote state.
    - dir_prefixes are rebuilt from verified entries + preserved failed/remote-only objects.
    - Ancestor dirs strictly above scope receive propagated child mtimes when already present.
    Returns (new_dirindexes_by_dir, emptied_ancestor_dirs).
    """
    rclonelink_suffix = cfg["rclonelink_suffix"]
    precision = cfg["mtime_precision"]
    delete_stale = cfg["delete_stale"]
    s3_prefix = cfg["s3_prefix"]

    def _in_dir_prefixes(dpath: str) -> bool:
        return any(is_prefix_within(dpath, dp) for dp in dir_prefixes)

    def _keep_old_entry(s3_key: str, force_check_failed: bool) -> bool:
        if s3_key in verified_entries or s3_key in deleted_keys:
            return False
        if force_check_failed:
            return remote_index is None or s3_key in remote_index
        if remote_index is not None:
            return s3_key in remote_index
        return not delete_stale

    files_by_dir: dict[str, dict[str, dict]] = {}
    symlinks_by_dir: dict[str, dict[str, dict]] = {}
    children_by_dir: dict[str, set[str]] = {}

    def _register_dir(dpath: str) -> None:
        files_by_dir.setdefault(dpath, {})
        symlinks_by_dir.setdefault(dpath, {})
        children_by_dir.setdefault(dpath, set())
        curr = dpath
        while curr != "":
            parent = posixpath.dirname(curr)
            if not _in_dir_prefixes(parent):
                break
            files_by_dir.setdefault(parent, {})
            symlinks_by_dir.setdefault(parent, {})
            children_by_dir.setdefault(parent, set()).add(posixpath.basename(curr))
            curr = parent

    # 1. Seed verified entries inside dir_prefixes
    for s3_key, entry in verified_entries.items():
        dpath = posixpath.dirname(s3_key)
        if not _in_dir_prefixes(dpath):
            continue
        base = posixpath.basename(s3_key)
        _register_dir(dpath)
        if "target" in entry:
            link_name = (
                base[: -len(rclonelink_suffix)]
                if rclonelink_suffix and base.endswith(rclonelink_suffix)
                else base
            )
            symlinks_by_dir[dpath][link_name] = entry
        else:
            files_by_dir[dpath][base] = entry

    # 2. Preserve old entries inside dir_prefixes for failed uploads & non-deleted remote-only objects
    for dpath, old_data in old_dirindexes.items():
        if not _in_dir_prefixes(dpath):
            continue
        for fname, entry in old_data.get("files", {}).items():
            s3_key = _join_key(dpath, fname)
            if _keep_old_entry(s3_key, s3_key in failed_keys):
                _register_dir(dpath)
                files_by_dir[dpath][fname] = entry
        for link_name, entry in old_data.get("symlinks", {}).items():
            s3_key = _join_key(dpath, f"{link_name}{rclonelink_suffix}")
            if _keep_old_entry(s3_key, s3_key in failed_keys):
                _register_dir(dpath)
                symlinks_by_dir[dpath][link_name] = entry

    # 3. Build dir_prefix payloads deepest-first so child dir mtimes propagate upward
    new_dirindexes: dict[str, dict] = {}
    dir_mtimes: dict[str, int | float] = {}
    sorted_scope_dirs = sorted(
        files_by_dir.keys(),
        key=lambda d: (-1 if d == "" else d.count("/"), d),
        reverse=True,
    )
    for dpath in sorted_scope_dirs:
        files = files_by_dir[dpath]
        symlinks = symlinks_by_dir[dpath]
        dirs = {
            child: {"mtime": dir_mtimes[_join_key(dpath, child)]}
            for child in sorted(children_by_dir[dpath])
            if _join_key(dpath, child) in dir_mtimes
        }
        if not files and not symlinks and not dirs:
            continue
        dir_mtime = _compute_dir_mtime(files, symlinks, dirs, precision)
        dir_mtimes[dpath] = dir_mtime
        new_dirindexes[dpath] = {
            "version": DIRINDEX_VERSION,
            "path": dpath,
            "mtime": dir_mtime,
            "dirs": dict(sorted(dirs.items())),
            "files": dict(sorted(files.items())),
            "symlinks": dict(sorted(symlinks.items())),
        }

    # 4. Propagate updated child mtimes upward into existing ancestor dirindex.json files
    emptied_ancestors: set[str] = set()
    for anc in reversed(_ancestor_dirs_for_scopes(dir_prefixes)):
        old_anc = old_dirindexes.get(anc)
        if old_anc is None:
            if anc == "" and s3_prefix != "":
                logger.info(
                    "Root dirindex '/' not found (normal when syncing prefix '%s').",
                    s3_prefix,
                )
            else:
                logger.warning(
                    "Ancestor dirindex '%s' not found; run a full sync once to populate it.",
                    anc or "/",
                )
            continue

        files = dict(old_anc.get("files", {}))
        symlinks = dict(old_anc.get("symlinks", {}))
        dirs = {k: dict(v) for k, v in old_anc.get("dirs", {}).items()}

        candidate_children = set(dirs.keys())
        for d in new_dirindexes:
            if d != "" and posixpath.dirname(d) == anc:
                candidate_children.add(posixpath.basename(d))

        for child_name in sorted(candidate_children):
            child_dpath = _join_key(anc, child_name)
            if child_dpath in new_dirindexes:
                dirs[child_name] = {"mtime": new_dirindexes[child_dpath]["mtime"]}
            elif _in_dir_prefixes(child_dpath) or child_dpath in emptied_ancestors:
                dirs.pop(child_name, None)

        if not files and not symlinks and not dirs:
            emptied_ancestors.add(anc)
            continue

        new_dirindexes[anc] = {
            "version": DIRINDEX_VERSION,
            "path": anc,
            "mtime": _compute_dir_mtime(files, symlinks, dirs, precision),
            "dirs": dict(sorted(dirs.items())),
            "files": dict(sorted(files.items())),
            "symlinks": dict(sorted(symlinks.items())),
        }

    return new_dirindexes, emptied_ancestors


def sync_dirindexes(
    s3_client,
    bucket: str,
    new_dirindexes: dict[str, dict],
    raw_bytes_by_dir: dict[str, bytes],
    listed_dirindex_keys: set[str],
    dir_prefixes: list[str],
    emptied_ancestors: set[str],
    log_handler: ProgressAwareHandler,
    cfg: dict,
) -> tuple[int, int, int, int, int]:
    """
    Upload changed shadow dirindex.json objects and (when delete_stale is True) delete
    orphaned dirindex.json objects strictly under dir_prefixes or emptied_ancestors.
    Returns (uploaded, skipped, failed, deleted, delete_failed).
    """
    clean_root = cfg["dirindex_prefix"].strip("/")
    uploaded = skipped = failed = 0
    to_upload: list[tuple[str, bytes, str]] = []

    for dpath, payload in sorted(new_dirindexes.items()):
        body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        if cfg["incremental"] and raw_bytes_by_dir.get(dpath) == body:
            skipped += 1
            continue
        key = dir_to_dirindex_key(dpath, clean_root)
        mtime_str = normalize_mtime(float(payload["mtime"]), cfg["mtime_precision"])
        to_upload.append((key, body, mtime_str))

    def _put_one(key: str, body: bytes, mtime_str: str) -> bool:
        if cfg["dry_run"]:
            if cfg["show_uploaded"]:
                logger.info("[DRY-RUN] Upload dirindex %s (%d bytes)", key, len(body))
            return True
        kwargs: dict = {
            "Bucket": bucket,
            "Key": key,
            "Body": body,
            "ContentType": "application/json; charset=utf-8",
            "CacheControl": cfg["dirindex_cache_control"],
            "ChecksumSHA256": compute_bytes_sha256_b64(body),
            "Metadata": {cfg["mtime_metadata_key"].lower(): mtime_str},
        }
        if cfg.get("dirindex_acl"):
            kwargs["ACL"] = cfg["dirindex_acl"]
        try:
            s3_client.put_object(**kwargs)
            if cfg["show_uploaded"]:
                logger.info("Uploaded dirindex: %s", key)
            return True
        except (ClientError, BotoCoreError) as exc:
            logger.error("Failed to upload dirindex %s: %s", key, exc)
            return False

    if to_upload:
        with scan_phase(
            log_handler, "Updating dirindex", cfg, total=len(to_upload)
        ) as up_progress:
            done = 0
            with ThreadPoolExecutor(max_workers=cfg["max_workers"]) as pool:
                futures = {pool.submit(_put_one, k, b, m): k for k, b, m in to_upload}
                for fut in as_completed(futures):
                    done += 1
                    if fut.result():
                        uploaded += 1
                    else:
                        failed += 1
                    up_progress.update(
                        current=done,
                        status=f"Up: {uploaded} Err: {failed}",
                        path=futures[fut],
                    )

    deleted = delete_failed = 0
    if cfg["delete_stale"]:
        expected_keys = {dir_to_dirindex_key(d, clean_root) for d in new_dirindexes}
        candidate_keys = set(listed_dirindex_keys) | {
            dir_to_dirindex_key(a, clean_root) for a in emptied_ancestors
        }
        stale_keys = sorted(
            k
            for k in candidate_keys
            if k not in expected_keys
            and (d := dirindex_key_to_dir(k, clean_root)) is not None
            and (
                any(is_prefix_within(d, dp) for dp in dir_prefixes)
                or d in emptied_ancestors
            )
        )
        deleted, delete_failed, _ = _delete_keys_batched(
            s3_client, bucket, stale_keys, cfg["dry_run"], "stale dirindex"
        )

    return uploaded, skipped, failed, deleted, delete_failed


def parse_args() -> dict:
    """Parse optional CLI overrides on top of CONFIG."""
    parser = argparse.ArgumentParser(description="Incrementally sync local folder to OVH S3.")
    parser.add_argument("--local-root", default=CONFIG["local_root"], help="Local root folder")
    parser.add_argument("--bucket", default=CONFIG["bucket"], help="Target OVH S3 bucket")
    parser.add_argument("--prefix", default=CONFIG["s3_prefix"], help="Destination S3 key prefix")
    parser.add_argument("--endpoint", default=CONFIG["endpoint_url"], help="OVH S3 endpoint URL")
    parser.add_argument("--region", default=CONFIG["region_name"], help="OVH S3 region")
    parser.add_argument(
        "--acl",
        default=CONFIG["acl"],
        help="Canned ACL for uploaded objects (default: public-read; pass '' to omit)",
    )
    parser.add_argument(
        "--no-dirindex",
        action="store_true",
        help="Disable generating and reading shadow _dirindex/<path>/dirindex.json files",
    )
    parser.add_argument(
        "--dirindex-prefix",
        default=CONFIG["dirindex_prefix"],
        help="Shadow S3 prefix storing dirindex.json manifests (default: _dirindex)",
    )
    parser.add_argument(
        "--dirindex-acl",
        default=CONFIG["dirindex_acl"],
        help="Canned ACL for _dirindex objects (default: omit/private; pass 'public-read' to expose publicly)",
    )
    parser.add_argument(
        "--subpath",
        action="append",
        dest="include_paths",
        help="Relative directory subtree to sync (repeatable; defaults to full tree)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=CONFIG["max_workers"],
        help="Number of parallel workers",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-upload all files and dirindex.json manifests even if unchanged",
    )
    parser.add_argument(
        "--no-mtime",
        action="store_true",
        help="Do not store or verify file mtime metadata (x-amz-meta-mtime)",
    )
    parser.add_argument(
        "--mtime-precision",
        type=int,
        default=CONFIG["mtime_precision"],
        help="Decimal places when rounding mtime timestamps (default: 0 for whole seconds)",
    )
    parser.add_argument(
        "--delete-stale",
        "--delete",
        action="store_true",
        default=CONFIG["delete_stale"],
        help="Delete remote objects under the synced prefix that no longer exist locally",
    )
    parser.add_argument(
        "--delete-index",
        action="store_true",
        default=CONFIG["delete_index_html"],
        help="Allow stale deletion to remove remote index.html files (default: keep them)",
    )
    parser.add_argument(
        "--show-uploaded",
        action="store_true",
        default=CONFIG["show_uploaded"],
        help="Log each uploaded file (disabled by default)",
    )
    parser.add_argument(
        "--no-progress",
        action="store_true",
        help="Disable live progress, speed, runtime, and ETA reporting",
    )
    parser.add_argument("--dry-run", action="store_true", default=CONFIG["dry_run"])
    args = parser.parse_args()

    cfg = dict(CONFIG)
    cfg["local_root"] = args.local_root
    cfg["bucket"] = args.bucket
    try:
        cfg["s3_prefix"] = normalize_s3_prefix(args.prefix)
        cfg["dirindex_prefix"] = normalize_s3_prefix(args.dirindex_prefix)
    except ValueError as exc:
        parser.error(str(exc))

    cfg["generate_dirindex"] = CONFIG["generate_dirindex"] and not args.no_dirindex
    if cfg["generate_dirindex"]:
        if not cfg["dirindex_prefix"]:
            parser.error("--dirindex-prefix cannot be empty when dirindex is enabled.")
        if cfg["s3_prefix"] and is_prefix_within(cfg["s3_prefix"], cfg["dirindex_prefix"]):
            parser.error(
                f"--prefix '{cfg['s3_prefix']}' cannot overlap --dirindex-prefix '{cfg['dirindex_prefix']}'."
            )

    cfg["endpoint_url"] = args.endpoint
    cfg["region_name"] = args.region
    cfg["acl"] = args.acl.strip() if args.acl else None
    cfg["dirindex_acl"] = args.dirindex_acl.strip() if args.dirindex_acl else None
    cfg["max_workers"] = max(1, args.workers)
    cfg["mtime_precision"] = max(0, args.mtime_precision)
    cfg["delete_stale"] = args.delete_stale
    cfg["delete_index_html"] = args.delete_index
    cfg["show_uploaded"] = args.show_uploaded
    cfg["dry_run"] = args.dry_run
    if args.no_mtime:
        cfg["preserve_mtime"] = False
    if args.no_progress:
        cfg["show_progress"] = False
    if args.force:
        cfg["incremental"] = False
    if args.include_paths:
        cfg["include_paths"] = args.include_paths
    return cfg


def main() -> int:
    log_handler = setup_logging()
    cfg = parse_args()
    local_root = Path(cfg["local_root"]).resolve()

    if not local_root.is_dir():
        logger.error("local_root does not exist or is not a directory: %s", local_root)
        return 1

    scope_roots = build_scope_roots(local_root, cfg["include_paths"])
    if not scope_roots:
        logger.error("No valid directory paths to sync.")
        return 1

    dir_prefixes = compute_dir_prefixes(local_root, scope_roots, cfg["s3_prefix"])

    with scan_phase(log_handler, "Scanning local files", cfg) as scan_progress:
        items, sums_files, collected_files = collect_items_to_sync(
            local_root, scope_roots, cfg, progress=scan_progress
        )

    manifest, missing_in_manifest = load_sha256_manifest(
        local_root, scope_roots, sums_files, collected_files, log_handler, cfg
    )

    if not items and not cfg["delete_stale"]:
        logger.info("No files or symlinks found to sync.")
        return 1 if missing_in_manifest > 0 else 0

    total_bytes = sum(item.size for item in items)
    symlink_count = sum(1 for item in items if item.is_symlink)

    s3_client = create_s3_client(cfg)
    remote_index = None
    if cfg["incremental"] or cfg["delete_stale"]:
        remote_index = build_remote_index(
            s3_client, cfg["bucket"], dir_prefixes, log_handler, cfg
        )

    old_dirindexes: dict[str, dict] = {}
    raw_bytes_by_dir: dict[str, bytes] = {}
    listed_dirindex_keys: set[str] = set()
    if cfg["generate_dirindex"]:
        old_dirindexes, raw_bytes_by_dir, listed_dirindex_keys = load_remote_dirindexes(
            s3_client, cfg["bucket"], dir_prefixes, log_handler, cfg
        )

    logger.info(
        "Starting %s sync of %d item(s) (%d symlinks, %s, %d matched in %s, acl=%s, dirindex=%s, delete_stale=%s, delete_index_html=%s) with %d workers...",
        "incremental" if cfg["incremental"] else "full",
        len(items),
        symlink_count,
        format_bytes(total_bytes),
        sum(1 for item in items if not item.is_symlink and item.local_path in manifest),
        cfg["sha256sums_filename"],
        cfg["acl"] or "none",
        cfg["dirindex_prefix"] if cfg["generate_dirindex"] else "off",
        cfg["delete_stale"],
        cfg["delete_index_html"],
        cfg["max_workers"],
    )

    counts = {"uploaded": 0, "skipped": 0, "rejected": 0}
    head_calls = 0
    dirindex_skips = 0
    verified_entries: dict[str, dict] = {}
    failed_keys: set[str] = set()

    progress = ProgressTracker(
        total_files=len(items),
        total_bytes=total_bytes,
        enabled=cfg["show_progress"],
        log_interval=cfg["progress_interval"],
    )
    log_handler.tracker = progress

    if items:
        progress.start("progress-ticker")
        try:
            with ThreadPoolExecutor(max_workers=cfg["max_workers"]) as pool:
                futures = [
                    pool.submit(
                        sync_one_item,
                        s3_client,
                        cfg["bucket"],
                        item,
                        None if item.is_symlink else manifest.get(item.local_path),
                        remote_index,
                        old_dirindexes,
                        cfg,
                        progress,
                    )
                    for item in items
                ]
                for future in as_completed(futures):
                    status, s3_key, entry, used_head, via_dirindex = future.result()
                    counts[status] += 1
                    if used_head:
                        head_calls += 1
                    if via_dirindex:
                        dirindex_skips += 1
                    if status == "rejected":
                        failed_keys.add(s3_key)
                    elif entry is not None:
                        verified_entries[s3_key] = entry
        finally:
            progress.finish()
            log_handler.tracker = None

    deleted_stale = 0
    delete_failed = 0
    deleted_keys: set[str] = set()
    stale_listing_failed = False
    if cfg["delete_stale"]:
        if remote_index is None:
            stale_listing_failed = True
            logger.error(
                "Skipping stale deletion because remote object listing failed."
            )
        else:
            expected_keys = {item.s3_key for item in items}
            deleted_stale, delete_failed, deleted_keys = delete_stale_objects(
                s3_client,
                cfg["bucket"],
                expected_keys,
                remote_index,
                cfg["dry_run"],
                delete_index_html=cfg["delete_index_html"],
            )

    di_up = di_skip = di_fail = di_del = di_del_fail = 0
    if cfg["generate_dirindex"]:
        new_dirindexes, emptied_ancestors = rebuild_dirindexes(
            old_dirindexes=old_dirindexes,
            dir_prefixes=dir_prefixes,
            verified_entries=verified_entries,
            failed_keys=failed_keys,
            deleted_keys=deleted_keys,
            remote_index=remote_index,
            cfg=cfg,
        )
        di_up, di_skip, di_fail, di_del, di_del_fail = sync_dirindexes(
            s3_client=s3_client,
            bucket=cfg["bucket"],
            new_dirindexes=new_dirindexes,
            raw_bytes_by_dir=raw_bytes_by_dir,
            listed_dirindex_keys=listed_dirindex_keys,
            dir_prefixes=dir_prefixes,
            emptied_ancestors=emptied_ancestors,
            log_handler=log_handler,
            cfg=cfg,
        )

    logger.info(
        "Done. Uploaded: %d | Skipped (unchanged): %d (%d via dirindex, %d HEAD call(s)) | "
        "Rejected/Failed: %d | Deleted stale: %d (failed: %d) | "
        "Dirindex up: %d skip: %d err: %d del: %d (err: %d) | Missing from %s: %d",
        counts["uploaded"],
        counts["skipped"],
        dirindex_skips,
        head_calls,
        counts["rejected"],
        deleted_stale,
        delete_failed,
        di_up,
        di_skip,
        di_fail,
        di_del,
        di_del_fail,
        cfg["sha256sums_filename"],
        missing_in_manifest,
    )

    has_errors = (
        missing_in_manifest > 0
        or counts["rejected"] > 0
        or delete_failed > 0
        or stale_listing_failed
        or di_fail > 0
        or di_del_fail > 0
    )
    return 1 if has_errors else 0


if __name__ == "__main__":
    sys.exit(main())

