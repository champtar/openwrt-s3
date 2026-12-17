#!/usr/bin/env python3
"""Generate downloads.openwrt.org-style index.html pages directly on OVH S3 using shadow _dirindex/.../dirindex.json manifests only (no ListObjectsV2, no HeadObject)."""

from __future__ import annotations

import argparse
import base64
import hashlib
import html
import json
import logging
import math
import os
import posixpath
import re
import shutil
import sys
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from dataclasses import dataclass
from datetime import datetime, timezone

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
    # Root S3 key prefix(es) to index ([] or [""] = entire bucket)
    "s3_prefixes": ["releases"],
    # Shadow S3 prefix containing dirindex.json manifests written by sync_ovh_s3.py
    "dirindex_prefix": "_dirindex",
    # Also generate the bucket root /index.html when indexing sub-prefixes (if _dirindex/dirindex.json exists)
    "include_root_index": True,
    # When prefix(es) are nested (e.g. sub1/sub2), also regenerate shared ancestor index.html pages
    # from their existing _dirindex/<ancestor>/dirindex.json manifests
    "update_ancestors": False,
    # User metadata key written on uploaded index.html objects (matches sync_ovh_s3.py / rclone)
    "mtime_metadata_key": "mtime",
    # How <a href="..."> is generated for symlink entries:
    #   "target" -> link directly to the relative symlink target (works on static S3/CDN without rewrites)
    #   "name"   -> link to the symlink name itself (matches dir-index.cgi when edge proxy rewrites links)
    "symlink_href": "target",
    # How <a href="..."> is generated for directories, breadcrumbs, and directory symlinks:
    #   "dir"   -> link to "subdir/" and "/path/" (requires server/CDN index document redirect)
    #   "index" -> link to "subdir/index.html" and "/path/index.html" (works directly on S3 HTTPS endpoints)
    "dir_href": "dir",
    # Timestamp display timezone ("utc" or "local")
    "timezone": "utc",
    # Parallel worker count for fetching dirindex.json and uploading index.html
    "max_workers": 16,
    # Canned ACL applied to uploaded index.html objects (set to "" or None to omit ACL header)
    "acl": "public-read",
    # HTTP headers for generated index.html pages
    "content_type": "text/html; charset=utf-8",
    "cache_control": "public, max-age=60, must-revalidate",
    # Regex patterns (matched against virtual path "/...") excluded from directory listings
    "hidden_patterns": [
        r"/\.[^/]+$",
        r"(?:^|/)index\.html$",
    ],
    # Virtual path regexes that trigger the two-table target layout (Image Files + Supplementary Files)
    "target_dir_patterns": [
        r"/targets/[^/]+/[^/]+/?$",
        r"/(?:backfire|kamikaze)/[^/]+/[^/]+/?$",
        r"/(?:attitude_adjustment|barrier_breaker|chaos_calmer)/[^/]+/[^/]+/[^/]+/?$",
    ],
    # Footer HTML matching dir-index.cgi
    "footer_html": 'Open Source Downloads supported by <a href="https://www.fastly.com/">Fastly CDN</a>.',
    # Output & progress settings
    "show_uploaded": False,
    "show_progress": True,
    "progress_interval": 5.0,
    "dry_run": False,
}

DIRINDEX_VERSION = 1
DIRINDEX_FILENAME = "dirindex.json"

STYLE_CSS = """  <style type="text/css">
  html, body {
    margin: 0;
    padding: 0;
    height: 100%;
  }
  body {
    color: #333;
    padding-top: 2em;
    font-family: Helvetica,Arial,sans-serif;
    width: 90%;
    min-width: 700px;
    max-width: 1100px;
    margin: auto;
    font-size: 120%;
    background-color: #ddd;
  }
  h1 {
    font-size: 120%;
    line-height: 1em;
  }
  h2 {
    font-size: 100%;
    line-height: 1em;
  }
  table {
    width: 100%;
    box-shadow: 0 0 0.5em #999;
    margin: 0;
    border: none !important;
    margin-bottom: 2em;
    border-collapse: collapse;
    border-spacing: 0;
  }
  th {
    background: #000;
    background: -webkit-linear-gradient(top, #444, #000);
    background: -moz-linear-gradient(top, #444, #000);
    background: -ms-linear-gradient(top, #444, #000);
    background: -o-linear-gradient(top, #444, #000);
    background: linear-gradient(top, #444, #000);
    font-size: 14px;
    line-height: 24px;
    border: none;
    text-align: left;
    color: #fff;
  }
  tr {
    background: rgba(255, 255, 255, 0.8);
  }
  tr:hover {
    background: rgba(255, 255, 255, 0.6);
  }
  p, th, td {
    font-size: 14px;
  }
  th, td {
    height: 20px;
    vertical-align: middle;
    white-space: nowrap;
    padding: 0.2em 0.5em;
    border: 1px solid #ccc;
  }
  a:link, a:visited {
    color: #337ab7;
    font-weight: bold;
    text-decoration: none;
  }
  a:hover, a:active, a:focus {
    color: #23527c;
    text-decoration: underline;
  }
  .s {
    text-align: right;
    width: 15%;
  }
  .d {
    text-align: center;
    width: 15%;
  }
  .sh {
    font-family: monospace;
  }
  footer {
    font-size: 80%;
    text-align: right;
    margin: 1em 0;
  }
  </style>"""

METAFILE_PATTERNS = (
    r"packages",
    r"config\.seed",
    r"manifest",
    r"lede-imagebuilder",
    r"lede-sdk",
    r"[Oo]pen[Ww]rt-[Ii]mage[Bb]uilder",
    r"[Oo]pen[Ww]rt-[Ss][Dd][Kk]",
    r"[Oo]pen[Ww]rt-[Tt]oolchain",
    r"md5sums",
    r"sha256sums",
)
METAFILES_RE = re.compile("|".join(METAFILE_PATTERNS))

TARGET_TWO_LEVEL_RE = re.compile(r"/([^0-9][^/]+)/([^/]+)/?$")
TARGET_ONE_LEVEL_RE = re.compile(r"/([^/]+)/?$")

EPOCH_UTC = datetime.fromtimestamp(0, tz=timezone.utc)
logger = logging.getLogger("ovh-s3-index")


@dataclass(frozen=True)
class DirEntry:
    """Rendered directory entry (subdirectory, regular file, or symlink)."""

    name: str
    href: str
    is_dir: bool
    size: int | None
    mtime: datetime
    sha256: str | None = None
    link_target: str | None = None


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
    """Return True if normalized path equals parent or is nested inside parent."""
    return parent == "" or path == parent or path.startswith(f"{parent}/")


def is_under_dirindex(key: str, dirindex_prefix: str) -> bool:
    """Return True if key equals or resides inside dirindex_prefix."""
    clean = dirindex_prefix.strip("/")
    return bool(clean) and (key == clean or key.startswith(f"{clean}/"))


def _join_key(dpath: str, name: str) -> str:
    return f"{dpath}/{name}" if dpath else name


def dir_to_dirindex_key(dpath: str, dirindex_prefix: str) -> str:
    """Map a normalized directory path ('' or 'releases/25.12.6') to its shadow dirindex.json key."""
    clean_root = dirindex_prefix.strip("/")
    clean_dir = dpath.strip("/")
    return (
        f"{clean_root}/{clean_dir}/{DIRINDEX_FILENAME}"
        if clean_dir
        else f"{clean_root}/{DIRINDEX_FILENAME}"
    )


def deduplicate_prefixes(raw_prefixes: list[str]) -> list[str]:
    """
    Normalize prefixes and remove exact duplicates and nested overlapping paths.
    An empty list or any entry normalizing to '' collapses to [''] (full bucket).
    """
    if not raw_prefixes:
        return [""]

    normalized_unique = sorted(
        {normalize_s3_prefix(raw) for raw in raw_prefixes},
        key=lambda p: (-1 if p == "" else p.count("/"), p),
    )
    if "" in normalized_unique:
        return [""]

    deduped: list[str] = []
    for cand in normalized_unique:
        if not any(is_prefix_within(cand, kept) for kept in deduped):
            deduped.append(cand)
    return sorted(deduped)


def get_shared_ancestor_dirs(
    clean_prefixes: list[str], include_root_index: bool
) -> list[str]:
    """Return unique ancestor dirs strictly above clean_prefixes, ordered shallowest-first."""
    if not clean_prefixes or "" in clean_prefixes:
        return []

    ancestors: set[str] = set()
    for prefix in clean_prefixes:
        curr = posixpath.dirname(prefix)
        while True:
            if curr == "":
                if include_root_index:
                    ancestors.add("")
                break
            ancestors.add(curr)
            curr = posixpath.dirname(curr)

    return sorted(ancestors, key=lambda d: (-1 if d == "" else d.count("/"), d))


def resolve_symlink_target_path(link_dir: str, raw_target: str) -> str | None:
    """Resolve a symlink target to a normalized bucket-relative S3 path, or None if external/invalid."""
    target = raw_target.strip()
    if not target or target.startswith(("http://", "https://", "//", "#")):
        return None
    if target.startswith("/"):
        resolved = posixpath.normpath(target).lstrip("/")
    else:
        resolved = posixpath.normpath(posixpath.join(link_dir, target))
    if resolved == ".":
        return ""
    if resolved == ".." or resolved.startswith("../"):
        return None
    return resolved


def format_prefix_label(prefix: str) -> str:
    return f"/{prefix}/" if prefix else "/"


def normalize_mtime(dt: datetime) -> str:
    """Round a datetime to whole Unix seconds as a canonical string (matches sync_ovh_s3.py)."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return str(int(round(dt.timestamp())))


def parse_epoch_mtime(raw_value: object, fallback: datetime = EPOCH_UTC) -> datetime:
    """Parse a numeric Unix epoch timestamp from dirindex.json as a UTC datetime."""
    if raw_value is None or isinstance(raw_value, bool):
        return fallback
    try:
        epoch = float(raw_value)
        if not math.isfinite(epoch):
            return fallback
        return datetime.fromtimestamp(epoch, tz=timezone.utc)
    except (ValueError, TypeError, OverflowError, OSError):
        return fallback


def htmlenc(value: str) -> str:
    """HTML-escape text for safe insertion into tags and attributes."""
    return html.escape(value, quote=True)


def format_ctime(dt: datetime, tz_mode: str = "utc") -> str:
    """Format a datetime in POSIX localtime/ctime style ('Tue Feb 21 04:03:38 2017')."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    target_dt = dt.astimezone(timezone.utc if tz_mode == "utc" else None)
    return f"{target_dt.strftime('%a %b')} {target_dt.day:2d} {target_dt.strftime('%H:%M:%S %Y')}"


def format_duration(seconds: float) -> str:
    """Format seconds into MM:SS or HH:MM:SS."""
    total_sec = max(0, int(round(seconds)))
    hours, rem = divmod(total_sec, 3600)
    minutes, secs = divmod(rem, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}" if hours else f"{minutes:02d}:{secs:02d}"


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


class FetchProgressTracker(_BaseProgressTracker):
    """Progress reporter for fetching dirindex.json manifests (supports growing total)."""

    def __init__(
        self,
        label: str,
        total: int,
        enabled: bool = True,
        log_interval: float = 5.0,
    ):
        super().__init__(enabled=enabled and total > 0, log_interval=log_interval)
        self.label = label
        self.total = max(0, total)
        self.completed = 0
        self.loaded = 0
        self.missing = 0
        self.errors = 0
        self.last_path = ""

    def add_total(self, delta: int) -> None:
        if not self.enabled or delta <= 0:
            return
        with self._lock:
            self.total += delta

    def record(self, status: str, path: str = "") -> None:
        if not self.enabled:
            return
        with self._lock:
            self.completed += 1
            if status == "ok":
                self.loaded += 1
            elif status == "missing":
                self.missing += 1
            else:
                self.errors += 1
            if path:
                self.last_path = path
            self._maybe_draw_tty_unlocked(force=(self.completed >= self.total))

    def render_line_unlocked(
        self, now: float | None = None, final: bool = False
    ) -> str:
        elapsed = (time.monotonic() if now is None else now) - self._start_time
        remaining = max(0, self.total - self.completed)
        pct = min(100.0, (self.completed / self.total * 100.0) if self.total else 100.0)
        rate = (self.completed / elapsed) if elapsed > 0 else 0.0
        base = (
            f"{self.label}: {self.completed:,}/{self.total:,} ({pct:5.1f}%) | "
            f"Ok: {self.loaded:,} Miss: {self.missing:,} Err: {self.errors:,} | "
            f"{rate:,.0f} dir/s | Elapsed: {format_duration(elapsed)}"
        )
        if not final:
            if self.completed == 0 or elapsed <= 0:
                eta_str = "--:--"
            elif remaining == 0:
                eta_str = "00:00"
            else:
                eta_str = format_duration(remaining / rate)
            base = f"{base} | ETA: {eta_str}"
        if final or not self.last_path:
            return base
        if self.is_tty:
            cols = shutil.get_terminal_size(fallback=(100, 24)).columns
            max_len = cols - len(base) - 4
        else:
            max_len = 60
        if max_len < 16:
            return base
        shown = (
            self.last_path
            if len(self.last_path) <= max_len
            else self.last_path[: max_len - 3] + "..."
        )
        return f"{base} | {shown}"


class UploadProgressTracker(_BaseProgressTracker):
    """Progress reporter for index.html rendering and upload."""

    def __init__(self, total_pages: int, enabled: bool = True, log_interval: float = 5.0):
        super().__init__(enabled=enabled and total_pages > 0, log_interval=log_interval)
        self.total_pages = max(0, total_pages)
        self.completed = 0
        self.uploaded = 0
        self.failed = 0

    def record(self, status: str) -> None:
        if not self.enabled:
            return
        with self._lock:
            self.completed += 1
            if status == "uploaded":
                self.uploaded += 1
            else:
                self.failed += 1
            self._maybe_draw_tty_unlocked(force=(self.completed >= self.total_pages))

    def render_line_unlocked(
        self, now: float | None = None, final: bool = False
    ) -> str:
        elapsed = (time.monotonic() if now is None else now) - self._start_time
        remaining = max(0, self.total_pages - self.completed)
        pct = (self.completed / self.total_pages * 100.0) if self.total_pages else 100.0
        base = (
            f"Progress: {self.completed}/{self.total_pages} ({pct:5.1f}%) | "
            f"Up: {self.uploaded} Err: {self.failed} | "
            f"Elapsed: {format_duration(elapsed)}"
        )
        if final:
            return base
        if self.completed == 0 or elapsed <= 0:
            eta_str = "--:--"
        elif remaining == 0:
            eta_str = "00:00"
        else:
            eta_str = format_duration(remaining / (self.completed / elapsed))
        return f"{base} | ETA: {eta_str}"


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


def format_bucket_url(s3_client, bucket: str, path: str = "") -> str:
    """Return the full endpoint-qualified bucket/object URL."""
    endpoint = (getattr(s3_client.meta, "endpoint_url", None) or "").rstrip("/")
    clean_path = path.lstrip("/")
    if endpoint:
        return f"{endpoint}/{bucket}/{clean_path}"
    return f"s3://{bucket}/{clean_path}"


def is_hidden_vpath(vpath: str, hidden_regexes: list[re.Pattern[str]]) -> bool:
    """Return True if a virtual path matches any configured hidden pattern."""
    return any(rx.search(vpath) for rx in hidden_regexes)


def is_target_directory(virt: str, target_regexes: list[re.Pattern[str]]) -> bool:
    """Return True if a directory's virtual path should use the two-table target layout."""
    return any(rx.search(virt) for rx in target_regexes)


def dir_to_virtual_path(dir_path: str) -> str:
    clean = dir_path.strip("/")
    return f"/{clean}/" if clean else "/"


def dir_to_index_key(dir_path: str) -> str:
    clean = dir_path.strip("/")
    return f"{clean}/index.html" if clean else "index.html"


def _is_valid_dirindex(data: object) -> bool:
    return (
        isinstance(data, dict)
        and data.get("version") == DIRINDEX_VERSION
        and isinstance(data.get("dirs"), dict)
        and isinstance(data.get("files"), dict)
        and isinstance(data.get("symlinks"), dict)
    )


def _fetch_one_dirindex(
    s3_client,
    bucket: str,
    dpath: str,
    dirindex_prefix: str,
    is_optional: bool,
    warn_on_404: bool = True,
) -> tuple[str, dict | None, str]:
    """
    Fetch and validate one shadow dirindex.json via GetObject only.
    Returns (dpath, parsed_dict_or_none, status: 'ok'|'missing'|'error').
    """
    key = dir_to_dirindex_key(dpath, dirindex_prefix)
    url = format_bucket_url(s3_client, bucket, key)
    try:
        raw = s3_client.get_object(Bucket=bucket, Key=key)["Body"].read()
        data = json.loads(raw.decode("utf-8"))
        if not _is_valid_dirindex(data):
            if is_optional:
                logger.warning("Invalid or outdated dirindex %s; skipping.", url)
            else:
                logger.error("Invalid or outdated dirindex %s (expected version %d).", url, DIRINDEX_VERSION)
            return dpath, None, "error"
        return dpath, data, "ok"
    except ClientError as exc:
        code, message = _extract_s3_error(exc)
        if code in ("404", "NoSuchKey", "NotFound"):
            if is_optional:
                if warn_on_404:
                    if dpath == "":
                        logger.info(
                            "Root dirindex %s not found (normal when synced with --prefix); skipping /index.html.",
                            url,
                        )
                    else:
                        logger.warning("Optional dirindex %s not found; skipping.", url)
                return dpath, None, "missing"
            logger.error("Required dirindex %s not found.", url)
            return dpath, None, "error"
        if is_optional:
            logger.warning("Failed to fetch optional dirindex %s ([%s] %s).", url, code, message)
        else:
            logger.error("Failed to fetch dirindex %s ([%s] %s).", url, code, message)
        return dpath, None, "error"
    except (BotoCoreError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        if is_optional:
            logger.warning("Failed to read optional dirindex %s (%s).", url, exc)
        else:
            logger.error("Failed to read dirindex %s (%s).", url, exc)
        return dpath, None, "error"


def load_dirindexes(
    s3_client,
    bucket: str,
    clean_prefixes: list[str],
    optional_dirs: list[str],
    hidden_regexes: list[re.Pattern[str]],
    log_handler: ProgressAwareHandler,
    cfg: dict,
) -> tuple[dict[str, dict], int]:
    """
    Recursively walk shadow _dirindex/.../dirindex.json manifests via GetObject starting at
    clean_prefixes, plus single non-recursive GETs for optional_dirs (root/ancestors).
    Returns (dirindexes_by_dir, error_count).
    """
    clean_root = cfg["dirindex_prefix"]
    dirindexes: dict[str, dict] = {}
    errors = 0
    seen: set[str] = set()
    initial_jobs: list[tuple[str, bool, bool]] = []  # (dpath, recurse, is_optional)

    for p in clean_prefixes:
        if p not in seen:
            seen.add(p)
            initial_jobs.append((p, True, False))
    for d in optional_dirs:
        if d not in seen:
            seen.add(d)
            initial_jobs.append((d, False, True))

    if not initial_jobs:
        return dirindexes, 0

    progress = FetchProgressTracker(
        label="Loading dirindex",
        total=len(initial_jobs),
        enabled=cfg["show_progress"],
        log_interval=cfg["progress_interval"],
    )
    log_handler.tracker = progress
    progress.start("dirindex-progress")

    try:
        with ThreadPoolExecutor(max_workers=cfg["max_workers"]) as pool:
            in_flight = {
                pool.submit(
                    _fetch_one_dirindex, s3_client, bucket, dpath, clean_root, is_opt
                ): (dpath, recurse, is_opt)
                for dpath, recurse, is_opt in initial_jobs
            }
            while in_flight:
                done, _ = wait(in_flight.keys(), return_when=FIRST_COMPLETED)
                for fut in done:
                    dpath, recurse, is_opt = in_flight.pop(fut)
                    _, data, status = fut.result()
                    if status == "ok" and data is not None:
                        dirindexes[dpath] = data
                        if recurse:
                            new_children: list[str] = []
                            for child_name in sorted(data["dirs"].keys()):
                                if (
                                    not isinstance(child_name, str)
                                    or not child_name
                                    or child_name in (".", "..")
                                    or "/" in child_name
                                    or "\\" in child_name
                                ):
                                    logger.warning(
                                        "Ignoring invalid child dir name %r in %s",
                                        child_name,
                                        dir_to_dirindex_key(dpath, clean_root),
                                    )
                                    continue
                                child_dpath = _join_key(dpath, child_name)
                                if is_under_dirindex(child_dpath, clean_root):
                                    continue
                                if is_hidden_vpath(f"/{child_dpath}/", hidden_regexes):
                                    continue
                                if child_dpath not in seen:
                                    seen.add(child_dpath)
                                    new_children.append(child_dpath)
                            if new_children:
                                progress.add_total(len(new_children))
                                for child_dpath in new_children:
                                    in_flight[
                                        pool.submit(
                                            _fetch_one_dirindex,
                                            s3_client,
                                            bucket,
                                            child_dpath,
                                            clean_root,
                                            False,
                                        )
                                    ] = (child_dpath, True, False)
                    elif status == "error" and not is_opt:
                        errors += 1

                    progress.record(status, path=dir_to_dirindex_key(dpath, clean_root))
    finally:
        progress.finish()
        log_handler.tracker = None

    return dirindexes, errors


def resolve_symlink_targets(
    s3_client,
    bucket: str,
    dirindexes: dict[str, dict],
    clean_prefixes: list[str],
    hidden_regexes: list[re.Pattern[str]],
    log_handler: ProgressAwareHandler,
    cfg: dict,
) -> tuple[dict[str, datetime], dict[str, dict]]:
    """
    For scoped prefix runs, resolve out-of-scope symlink targets strictly via
    GetObject on _dirindex/<target>/dirindex.json (and, on 404 without a trailing '/',
    once on _dirindex/<parent>/dirindex.json to recover file metadata).
    Returns (target_dir_mtimes, target_parent_dirindexes).
    """
    if "" in clean_prefixes:
        return {}, {}

    clean_root = cfg["dirindex_prefix"]
    unresolved: dict[str, bool] = {}  # resolved_rel -> any_explicit_trailing_slash

    for dpath, dindex in dirindexes.items():
        for link_name, entry in dindex["symlinks"].items():
            if not isinstance(entry, dict):
                continue
            logical_key = _join_key(dpath, link_name)
            if is_hidden_vpath(f"/{logical_key}", hidden_regexes):
                continue
            raw_target = entry.get("target")
            if not isinstance(raw_target, str):
                continue
            resolved_rel = resolve_symlink_target_path(dpath, raw_target)
            if resolved_rel is None or resolved_rel in dirindexes:
                continue
            if is_under_dirindex(resolved_rel, clean_root):
                continue
            if is_hidden_vpath(f"/{resolved_rel}/", hidden_regexes):
                continue
            if resolved_rel != "":
                parent = posixpath.dirname(resolved_rel)
                base = posixpath.basename(resolved_rel)
                if parent in dirindexes:
                    parent_idx = dirindexes[parent]
                    if base in parent_idx["dirs"] or base in parent_idx["files"]:
                        continue
            is_explicit_dir = raw_target.rstrip().endswith("/")
            unresolved[resolved_rel] = unresolved.get(resolved_rel, False) or is_explicit_dir

    if not unresolved:
        return {}, {}

    logger.info("Resolving %d out-of-scope symlink target(s) via dirindex...", len(unresolved))
    target_dir_mtimes: dict[str, datetime] = {}
    fallback_parents: set[str] = set()

    progress = FetchProgressTracker(
        label="Resolving targets",
        total=len(unresolved),
        enabled=cfg["show_progress"],
        log_interval=cfg["progress_interval"],
    )
    log_handler.tracker = progress
    progress.start("target-progress")
    try:
        with ThreadPoolExecutor(max_workers=cfg["max_workers"]) as pool:
            futures = {
                pool.submit(
                    _fetch_one_dirindex,
                    s3_client,
                    bucket,
                    tgt_path,
                    clean_root,
                    True,
                    is_explicit_dir,
                ): (tgt_path, is_explicit_dir)
                for tgt_path, is_explicit_dir in sorted(unresolved.items())
            }
            for fut in as_completed(futures):
                tgt_path, is_explicit_dir = futures[fut]
                _, data, status = fut.result()
                if status == "ok" and data is not None:
                    target_dir_mtimes[tgt_path] = parse_epoch_mtime(data.get("mtime"))
                elif status == "missing" and not is_explicit_dir and tgt_path != "":
                    parent = posixpath.dirname(tgt_path)
                    if parent not in dirindexes:
                        fallback_parents.add(parent)
                progress.record(status, path=dir_to_dirindex_key(tgt_path, clean_root))
    finally:
        progress.finish()
        log_handler.tracker = None

    target_parent_dirindexes: dict[str, dict] = {}
    if fallback_parents:
        with ThreadPoolExecutor(max_workers=cfg["max_workers"]) as pool:
            pfutures = [
                pool.submit(
                    _fetch_one_dirindex, s3_client, bucket, parent, clean_root, True, False
                )
                for parent in sorted(fallback_parents)
            ]
            for fut in as_completed(pfutures):
                parent, data, status = fut.result()
                if status == "ok" and data is not None:
                    target_parent_dirindexes[parent] = data

    return target_dir_mtimes, target_parent_dirindexes


def render_h1(virt: str, dir_href_mode: str = "dir") -> str:
    """Render the breadcrumb <h1>Index of ...</h1> matching dir-index.cgi."""
    stripped = virt.rstrip("/")
    parts = stripped.split("/") if stripped else [""]
    if not parts:
        parts = [""]

    href_suffix = "index.html" if dir_href_mode == "index" else ""
    crumbs = []
    for idx, part in enumerate(parts):
        href = "/".join(parts[: idx + 1]) + "/" + href_suffix
        label = htmlenc(part) if idx > 0 else "<em>(root)</em>"
        crumbs.append(f'<a href="{htmlenc(href)}">{label}</a> / ')

    return f"<h1>Index of {''.join(crumbs)}</h1>\n"


def render_header(virt: str, dir_href_mode: str = "dir") -> str:
    """Render the HTML document header matching dir-index.cgi."""
    esc_virt = htmlenc(virt)
    return (
        "<!-- This directory index page generated by generate_s3_index.py -->\n"
        "<html><head>\n"
        f"{STYLE_CSS}\n"
        f"<title>Index of {esc_virt}</title></head>\n"
        "<body>\n"
        f"{render_h1(virt, dir_href_mode)}"
        "<hr>\n"
    )


def render_footer(footer_html: str) -> str:
    return f"<footer>{footer_html}</footer>\n</body></html>\n"


def render_target_row(entry: DirEntry, trim_prefix: str, tz_mode: str) -> str:
    """Render a single <tr> row for a target directory table (Image Files or Supplementary Files)."""
    checksum = "-" if (entry.is_dir or not entry.sha256) else entry.sha256
    size_str = "-" if (entry.is_dir or entry.size is None) else f"{entry.size / 1024:.1f} KB"
    date_str = format_ctime(entry.mtime, tz_mode)

    display_name = entry.name
    if trim_prefix and not entry.is_dir and display_name.startswith(trim_prefix):
        display_name = display_name[len(trim_prefix) :]

    suffix_slash = "/" if entry.is_dir else ""
    link_html = (
        f"<var> -&#62; {htmlenc(entry.link_target)}</var>"
        if entry.link_target is not None
        else ""
    )

    return (
        f'  <tr><td class="n"><a href="{htmlenc(entry.href)}">{htmlenc(display_name)}</a>'
        f"{suffix_slash}{link_html}</td>"
        f'<td class="sh">{htmlenc(checksum)}</td>'
        f'<td class="s">{size_str}</td>'
        f'<td class="d">{date_str}</td></tr>\n'
    )


def render_targets_page(
    entries: list[DirEntry],
    virt: str,
    tz_mode: str,
    footer_html: str,
    dir_href_mode: str = "dir",
) -> str:
    """Render a two-table target directory page matching dir-index.cgi's printtargets."""
    m2 = TARGET_TWO_LEVEL_RE.search(virt)
    if m2:
        target, subtarget = m2.group(1), m2.group(2)
    else:
        m1 = TARGET_ONE_LEVEL_RE.search(virt)
        target = m1.group(1) if m1 else ""
        subtarget = ""

    tuple_name = f"{target}/{subtarget}" if subtarget else target

    prefixes: dict[str, int] = {}
    for entry in entries:
        if entry.is_dir:
            continue
        base = entry.name
        needle_sub = f"-{target}-{subtarget}-" if subtarget else ""
        needle_tgt = f"-{target}-" if target else ""
        i1 = base.find(needle_sub) if needle_sub else -1
        i2 = base.find(needle_tgt) if needle_tgt else -1
        if i1 > 0:
            cand = base[: i1 + len(needle_sub)]
            prefixes[cand] = prefixes.get(cand, 0) + 1
        elif i2 > 0:
            cand = base[: i2 + len(needle_tgt)]
            prefixes[cand] = prefixes.get(cand, 0) + 1

    prefix = max(prefixes.items(), key=lambda kv: (kv[1], len(kv[0])))[0] if prefixes else ""

    images: list[DirEntry] = []
    metas: list[DirEntry] = []
    for entry in entries:
        if (
            not entry.is_dir
            and prefix
            and entry.name.startswith(prefix)
            and not METAFILES_RE.search(entry.name)
        ):
            images.append(entry)
        else:
            metas.append(entry)

    prefix_note = (
        f"<i>Shortened image file names below have the same prefix: <code>{htmlenc(prefix)}...</code></i>\n  "
        if prefix
        else ""
    )

    out = [
        render_header(virt, dir_href_mode),
        "  <h2>Image Files</h2>\n",
        f"  <p>These are the image files for the <b>{htmlenc(tuple_name)}</b> target.\n",
        "  Check that the sha256sum of the file you downloaded matches the sha256sum below.<br />\n",
        f"  {prefix_note}</p>\n",
        "<table>\n",
        '  <tr><th class="n">Image for your Device</th><th>sha256sum</th><th class="s">File Size</th><th class="d">Date</th></tr>\n',
    ]
    for entry in images:
        out.append(render_target_row(entry, prefix, tz_mode))
    out.append("</table>\n")

    out.extend(
        [
            "  <h2>Supplementary Files</h2>\n",
            f"  <p>These are supplementary resources for the <b>{htmlenc(tuple_name)}</b> target.\n",
            "  They include build tools, the imagebuilder, sha256sum, GPG signature file, and other useful files. </p>\n",
            "<table>\n",
            '  <tr><th class="n">Filename</th><th>sha256sum</th><th class="s">File Size</th><th class="d">Date</th></tr>\n',
        ]
    )
    for entry in metas:
        out.append(render_target_row(entry, "", tz_mode))
    out.append("</table>\n")
    out.append(render_footer(footer_html))
    return "".join(out)


def render_directory_page(
    entries: list[DirEntry],
    virt: str,
    tz_mode: str,
    footer_html: str,
    dir_href_mode: str = "dir",
) -> str:
    """Render a standard directory listing page matching dir-index.cgi's printdirectory."""
    out = [
        render_header(virt, dir_href_mode),
        "<table>\n",
        '  <tr><th class="n">File Name</th><th class="s">File Size</th><th class="d">Date</th></tr>\n',
    ]
    for entry in entries:
        link_html = (
            f"<var> -&#62; {htmlenc(entry.link_target)}</var>"
            if entry.link_target is not None
            else ""
        )
        if entry.is_dir:
            out.append(
                f'  <tr><td class="n"><a href="{htmlenc(entry.href)}">{htmlenc(entry.name)}</a>/{link_html}</td>'
                f'<td class="s">-</td>'
                f'<td class="d">{format_ctime(entry.mtime, tz_mode)}</td></tr>\n'
            )
        else:
            size_str = f"{entry.size / 1024:.1f} KB" if entry.size is not None else "-"
            out.append(
                f'  <tr><td class="n"><a href="{htmlenc(entry.href)}">{htmlenc(entry.name)}</a>{link_html}</td>'
                f'<td class="s">{size_str}</td>'
                f'<td class="d">{format_ctime(entry.mtime, tz_mode)}</td></tr>\n'
            )
    out.append("</table>\n")
    out.append(render_footer(footer_html))
    return "".join(out)


def _resolve_symlink_href(
    link_name: str,
    raw_target: str,
    target_is_dir: bool,
    mode: str,
    dir_href_mode: str = "dir",
) -> str:
    if mode == "name":
        if not target_is_dir:
            return link_name
        return f"{link_name}/index.html" if dir_href_mode == "index" else f"{link_name}/"
    if not target_is_dir:
        return raw_target
    base = raw_target if raw_target.endswith("/") else f"{raw_target}/"
    if dir_href_mode == "index" and not raw_target.startswith(("http://", "https://")):
        return f"{base}index.html"
    return base


def _entry_size(entry: dict) -> int | None:
    raw_size = entry.get("size")
    if isinstance(raw_size, (int, float)) and not isinstance(raw_size, bool):
        return int(raw_size)
    return None


def _entry_sha256(entry: dict) -> str | None:
    raw_sha = entry.get("sha256")
    if isinstance(raw_sha, str) and raw_sha.strip():
        return raw_sha.strip().lower()
    return None


def build_directory_tree(
    dirindexes: dict[str, dict],
    target_dir_mtimes: dict[str, datetime],
    target_parent_dirindexes: dict[str, dict],
    hidden_regexes: list[re.Pattern[str]],
    cfg: dict,
) -> tuple[dict[str, list[DirEntry]], dict[str, datetime]]:
    """Build per-directory DirEntry lists and directory mtimes purely from dirindex.json data."""
    symlink_href_mode = cfg["symlink_href"]
    dir_href_mode = cfg["dir_href"]

    dir_mtimes: dict[str, datetime] = {
        dpath: parse_epoch_mtime(dindex.get("mtime"))
        for dpath, dindex in dirindexes.items()
    }
    lookup_indexes = {**target_parent_dirindexes, **dirindexes}
    entries_by_dir: dict[str, list[DirEntry]] = {}

    for dpath, dindex in sorted(dirindexes.items()):
        entries: list[DirEntry] = []

        # Subdirectories
        for child_name, child_meta in sorted(dindex["dirs"].items()):
            child_dpath = _join_key(dpath, child_name)
            if is_hidden_vpath(f"/{child_dpath}/", hidden_regexes):
                continue
            if child_dpath in dir_mtimes:
                child_mtime = dir_mtimes[child_dpath]
            elif isinstance(child_meta, dict):
                child_mtime = parse_epoch_mtime(child_meta.get("mtime"))
            else:
                child_mtime = EPOCH_UTC
            dir_href = (
                f"{child_name}/index.html"
                if dir_href_mode == "index"
                else f"{child_name}/"
            )
            entries.append(
                DirEntry(
                    name=child_name,
                    href=dir_href,
                    is_dir=True,
                    size=None,
                    mtime=child_mtime,
                )
            )

        # Regular files
        for fname, fmeta in sorted(dindex["files"].items()):
            if fname == "index.html" or not isinstance(fmeta, dict):
                continue
            fkey = _join_key(dpath, fname)
            if is_hidden_vpath(f"/{fkey}", hidden_regexes):
                continue
            entries.append(
                DirEntry(
                    name=fname,
                    href=fname,
                    is_dir=False,
                    size=_entry_size(fmeta),
                    mtime=parse_epoch_mtime(fmeta.get("mtime")),
                    sha256=_entry_sha256(fmeta),
                )
            )

        # Symlinks
        for link_name, lmeta in sorted(dindex["symlinks"].items()):
            if not isinstance(lmeta, dict):
                continue
            logical_key = _join_key(dpath, link_name)
            if is_hidden_vpath(f"/{logical_key}", hidden_regexes):
                continue
            raw_target = lmeta.get("target")
            target_str = raw_target.strip("\r\n") if isinstance(raw_target, str) else ""
            link_mtime = parse_epoch_mtime(lmeta.get("mtime"))
            resolved_rel = resolve_symlink_target_path(dpath, target_str)

            parent_dir_entry = None
            parent_file_entry = None
            if resolved_rel is not None and resolved_rel != "":
                pidx = lookup_indexes.get(posixpath.dirname(resolved_rel))
                if pidx is not None:
                    base = posixpath.basename(resolved_rel)
                    cand_dir = pidx["dirs"].get(base)
                    cand_file = pidx["files"].get(base)
                    if isinstance(cand_dir, dict):
                        parent_dir_entry = cand_dir
                    if isinstance(cand_file, dict):
                        parent_file_entry = cand_file

            if resolved_rel is not None and resolved_rel in dir_mtimes:
                target_is_dir = True
                target_size = None
                target_mtime = dir_mtimes[resolved_rel]
                target_sha256 = None
            elif parent_dir_entry is not None:
                target_is_dir = True
                target_size = None
                target_mtime = parse_epoch_mtime(parent_dir_entry.get("mtime"), link_mtime)
                target_sha256 = None
            elif resolved_rel is not None and resolved_rel in target_dir_mtimes:
                target_is_dir = True
                target_size = None
                target_mtime = target_dir_mtimes[resolved_rel]
                target_sha256 = None
            elif target_str.rstrip().endswith("/"):
                target_is_dir = True
                target_size = None
                target_mtime = link_mtime
                target_sha256 = None
            elif parent_file_entry is not None:
                target_is_dir = False
                target_size = _entry_size(parent_file_entry)
                target_mtime = parse_epoch_mtime(parent_file_entry.get("mtime"), link_mtime)
                target_sha256 = _entry_sha256(parent_file_entry)
            else:
                target_is_dir = False
                target_size = _entry_size(lmeta)
                target_mtime = link_mtime
                target_sha256 = None

            href = _resolve_symlink_href(
                link_name, target_str, target_is_dir, symlink_href_mode, dir_href_mode
            )
            entries.append(
                DirEntry(
                    name=link_name,
                    href=href,
                    is_dir=target_is_dir,
                    size=target_size,
                    mtime=target_mtime,
                    sha256=target_sha256,
                    link_target=target_str,
                )
            )

        if not entries:
            continue

        # Sort directories first, then lexicographically by name (matches dir-index.cgi)
        entries.sort(key=lambda e: (not e.is_dir, e.name))
        entries_by_dir[dpath] = entries
        if dindex.get("mtime") is None:
            dir_mtimes[dpath] = max(e.mtime for e in entries)

    return entries_by_dir, dir_mtimes


def upload_one_index(
    s3_client,
    bucket: str,
    dpath: str,
    entries: list[DirEntry],
    dir_mtime: datetime,
    target_regexes: list[re.Pattern[str]],
    cfg: dict,
    progress: UploadProgressTracker,
) -> str:
    """Render and upload one directory's index.html with x-amz-meta-mtime."""
    virt = dir_to_virtual_path(dpath)
    index_key = dir_to_index_key(dpath)
    mtime_str = normalize_mtime(dir_mtime)

    if is_target_directory(virt, target_regexes):
        html_text = render_targets_page(
            entries=entries,
            virt=virt,
            tz_mode=cfg["timezone"],
            footer_html=cfg["footer_html"],
            dir_href_mode=cfg["dir_href"],
        )
    else:
        html_text = render_directory_page(
            entries=entries,
            virt=virt,
            tz_mode=cfg["timezone"],
            footer_html=cfg["footer_html"],
            dir_href_mode=cfg["dir_href"],
        )

    body_bytes = html_text.encode("utf-8")
    b64_sha256 = base64.b64encode(hashlib.sha256(body_bytes).digest()).decode("ascii")

    if cfg["dry_run"]:
        if cfg["show_uploaded"]:
            logger.info(
                "[DRY-RUN] Upload %s (%d bytes, mtime=%s)",
                format_bucket_url(s3_client, bucket, index_key),
                len(body_bytes),
                mtime_str,
            )
        progress.record("uploaded")
        return "uploaded"

    put_kwargs: dict = {
        "Bucket": bucket,
        "Key": index_key,
        "Body": body_bytes,
        "ContentType": cfg["content_type"],
        "CacheControl": cfg["cache_control"],
        "ChecksumSHA256": b64_sha256,
        "Metadata": {cfg["mtime_metadata_key"].lower(): mtime_str},
    }
    if cfg["acl"]:
        put_kwargs["ACL"] = cfg["acl"]

    try:
        s3_client.put_object(**put_kwargs)
        if cfg["show_uploaded"]:
            logger.info("Uploaded: %s (mtime=%s)", index_key, mtime_str)
        progress.record("uploaded")
        return "uploaded"
    except (ClientError, BotoCoreError) as exc:
        logger.error(
            "Failed to upload %s: %s",
            format_bucket_url(s3_client, bucket, index_key),
            exc,
        )
        progress.record("failed")
        return "failed"


def parse_args() -> dict:
    """Parse optional CLI overrides on top of CONFIG."""
    parser = argparse.ArgumentParser(
        description="Generate OpenWrt-style index.html pages on OVH S3 from _dirindex manifests only."
    )
    parser.add_argument("--bucket", default=CONFIG["bucket"], help="Target OVH S3 bucket")
    parser.add_argument(
        "--prefix",
        action="append",
        dest="s3_prefixes",
        default=None,
        help="S3 key prefix to index (repeatable; overlapping prefixes are deduplicated; pass '' for entire bucket)",
    )
    parser.add_argument(
        "--dirindex-prefix",
        default=CONFIG["dirindex_prefix"],
        help="Shadow S3 prefix storing dirindex.json manifests (default: _dirindex)",
    )
    parser.add_argument("--endpoint", default=CONFIG["endpoint_url"], help="OVH S3 endpoint URL")
    parser.add_argument("--region", default=CONFIG["region_name"], help="OVH S3 region")
    parser.add_argument(
        "--acl",
        default=CONFIG["acl"],
        help="Canned ACL for uploaded index.html files (default: public-read; pass '' to omit)",
    )
    parser.add_argument(
        "--no-root-index",
        action="store_true",
        help="Do not generate bucket root /index.html when indexing sub-prefixes",
    )
    parser.add_argument(
        "--update-ancestors",
        action="store_true",
        default=CONFIG["update_ancestors"],
        help="When indexing nested prefix(es), also regenerate shared ancestor index.html pages from their dirindex.json",
    )
    parser.add_argument(
        "--symlink-href",
        choices=("target", "name"),
        default=CONFIG["symlink_href"],
        help="Link target for symlink entries: 'target' (default) or 'name'",
    )
    parser.add_argument(
        "--dir-href",
        choices=("dir", "index"),
        default=CONFIG["dir_href"],
        help="Directory and breadcrumb link style: 'dir' (trailing slash, default) or 'index' (append index.html)",
    )
    parser.add_argument(
        "--timezone",
        choices=("utc", "local"),
        default=CONFIG["timezone"],
        help="Timezone used for displayed file dates (default: utc)",
    )
    parser.add_argument("--footer", default=CONFIG["footer_html"], help="Footer HTML string")
    parser.add_argument(
        "--workers",
        type=int,
        default=CONFIG["max_workers"],
        help="Number of parallel workers",
    )
    parser.add_argument(
        "--show-uploaded",
        action="store_true",
        default=CONFIG["show_uploaded"],
        help="Log each uploaded index.html key",
    )
    parser.add_argument(
        "--no-progress",
        action="store_true",
        help="Disable live progress and ETA reporting",
    )
    parser.add_argument("--dry-run", action="store_true", default=CONFIG["dry_run"])
    args = parser.parse_args()

    cfg = dict(CONFIG)
    raw_prefixes = (
        args.s3_prefixes if args.s3_prefixes is not None else list(CONFIG["s3_prefixes"])
    )
    try:
        cfg["s3_prefixes"] = deduplicate_prefixes(raw_prefixes)
        cfg["dirindex_prefix"] = normalize_s3_prefix(args.dirindex_prefix)
    except ValueError as exc:
        parser.error(str(exc))
    cfg["_raw_prefixes"] = raw_prefixes

    if not cfg["dirindex_prefix"]:
        parser.error("--dirindex-prefix cannot be empty.")
    for prefix in cfg["s3_prefixes"]:
        if prefix and is_prefix_within(prefix, cfg["dirindex_prefix"]):
            parser.error(
                f"--prefix '{prefix}' cannot overlap --dirindex-prefix '{cfg['dirindex_prefix']}'."
            )

    cfg["bucket"] = args.bucket
    cfg["endpoint_url"] = args.endpoint
    cfg["region_name"] = args.region
    cfg["acl"] = args.acl.strip() if args.acl else None
    cfg["update_ancestors"] = args.update_ancestors
    cfg["symlink_href"] = args.symlink_href
    cfg["dir_href"] = args.dir_href
    cfg["timezone"] = args.timezone
    cfg["footer_html"] = args.footer
    cfg["max_workers"] = max(1, args.workers)
    cfg["show_uploaded"] = args.show_uploaded
    cfg["dry_run"] = args.dry_run
    if args.no_root_index:
        cfg["include_root_index"] = False
    if args.no_progress:
        cfg["show_progress"] = False
    return cfg


def main() -> int:
    log_handler = setup_logging()
    cfg = parse_args()
    s3_client = create_s3_client(cfg)
    clean_prefixes: list[str] = cfg["s3_prefixes"]
    raw_prefixes: list[str] = cfg.pop("_raw_prefixes", clean_prefixes)
    is_full_bucket = "" in clean_prefixes

    if len(raw_prefixes) > len(clean_prefixes):
        logger.info(
            "Deduplicated %d overlapping prefix(es) to: %s",
            len(raw_prefixes),
            ", ".join(format_prefix_label(p) for p in clean_prefixes),
        )

    if not is_full_bucket and cfg["update_ancestors"]:
        optional_dirs = get_shared_ancestor_dirs(
            clean_prefixes, cfg["include_root_index"]
        )
    elif not is_full_bucket and cfg["include_root_index"]:
        optional_dirs = [""]
    else:
        optional_dirs = []

    hidden_regexes = [re.compile(pat) for pat in cfg["hidden_patterns"]]
    prefix_labels = ", ".join(format_prefix_label(p) for p in clean_prefixes)
    logger.info(
        "Reading %s/ manifests for %s (no LIST, no HEAD)...",
        cfg["dirindex_prefix"],
        prefix_labels,
    )

    dirindexes, dirindex_errors = load_dirindexes(
        s3_client=s3_client,
        bucket=cfg["bucket"],
        clean_prefixes=clean_prefixes,
        optional_dirs=optional_dirs,
        hidden_regexes=hidden_regexes,
        log_handler=log_handler,
        cfg=cfg,
    )

    if not dirindexes:
        logger.error("No valid dirindex.json manifests loaded.")
        return 1

    target_dir_mtimes, target_parent_dirindexes = resolve_symlink_targets(
        s3_client=s3_client,
        bucket=cfg["bucket"],
        dirindexes=dirindexes,
        clean_prefixes=clean_prefixes,
        hidden_regexes=hidden_regexes,
        log_handler=log_handler,
        cfg=cfg,
    )

    entries_by_dir, dir_mtimes = build_directory_tree(
        dirindexes=dirindexes,
        target_dir_mtimes=target_dir_mtimes,
        target_parent_dirindexes=target_parent_dirindexes,
        hidden_regexes=hidden_regexes,
        cfg=cfg,
    )

    if not entries_by_dir:
        logger.info("No directories with visible entries found to index.")
        return 1 if dirindex_errors > 0 else 0

    target_regexes = [re.compile(pat) for pat in cfg["target_dir_patterns"]]
    link_count = sum(len(d["symlinks"]) for d in dirindexes.values())
    optional_set = set(optional_dirs)
    logger.info(
        "Generating index.html across %d director(y/ies) (%d target folder(s), %d ancestor/root, %d symlink(s), %d resolved out-of-scope target(s), dir_href=%s)...",
        len(entries_by_dir),
        sum(
            1
            for d in entries_by_dir
            if is_target_directory(dir_to_virtual_path(d), target_regexes)
        ),
        sum(1 for d in optional_set if d in entries_by_dir),
        link_count,
        len(target_dir_mtimes),
        cfg["dir_href"],
    )

    counts = {"uploaded": 0, "failed": 0}
    progress = UploadProgressTracker(
        total_pages=len(entries_by_dir),
        enabled=cfg["show_progress"],
        log_interval=cfg["progress_interval"],
    )
    log_handler.tracker = progress
    progress.start("index-progress")
    try:
        with ThreadPoolExecutor(max_workers=cfg["max_workers"]) as pool:
            futures = [
                pool.submit(
                    upload_one_index,
                    s3_client,
                    cfg["bucket"],
                    dpath,
                    entries,
                    dir_mtimes[dpath],
                    target_regexes,
                    cfg,
                    progress,
                )
                for dpath, entries in sorted(entries_by_dir.items())
            ]
            for fut in as_completed(futures):
                counts[fut.result()] += 1
    finally:
        progress.finish()
        log_handler.tracker = None

    logger.info(
        "Done. Uploaded: %d | Failed: %d | Dirindex errors: %d",
        counts["uploaded"],
        counts["failed"],
        dirindex_errors,
    )
    return 1 if (counts["failed"] > 0 or dirindex_errors > 0) else 0


if __name__ == "__main__":
    sys.exit(main())

