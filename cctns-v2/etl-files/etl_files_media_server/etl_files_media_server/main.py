#!/usr/bin/env python3
"""
DOPAMAS ETL - Files Media Server Downloader

Process name: etl_files_media_server

Reads file metadata from the `files` table and downloads actual files
from the DOPAMAS files API, uploading them directly to the shared MinIO
bucket -- no local file is written.

Key behavior:
- Uses DB_CONFIG from config.py (same .env-driven connection).
- Uses only the files API endpoint (API_CONFIG['files_url'] or base_url + /files).
- Table name is taken from env: FILES_TABLE (default: "files").
- For each row with a non-null file_id, determines the object key's folder
  (first path segment) based on:
    * source_type: crime, person, property, interrogation
    * source_field: FIR_COPY, MEDIA, INTERROGATION_REPORT, DOPAMS_DATA, IDENTITY_DETAILS
- Uploads to MinIO bucket MINIO_BUCKET (default "files") under key:
    crime/FIR_COPY                  -> crimes/{file_id}.{ext}
    person/IDENTITY_DETAILS         -> person/identitydetails/{file_id}.{ext}
    person/MEDIA                    -> person/media/{file_id}.{ext}
    property/MEDIA                  -> property/{file_id}.{ext}
    interrogation/MEDIA             -> interrogations/media/{file_id}.{ext}
    interrogation/INTERROGATION_REPORT -> interrogations/interrogationreport/{file_id}.{ext}
    interrogation/DOPAMS_DATA       -> interrogations/dopamsdata/{file_id}.{ext}
- Extension is derived from Content-Type (fallback: .pdf).
- Idempotency: if the object already exists in MinIO (checked via HEAD/list,
  no local disk involved), the download is skipped.
- Files API rate limit: 10 requests per minute (enforced by sleeping between requests).

FIX LOG:
- BUG FIX: download_attempts was being incremented TWICE on a successful download:
    once at the top of download_single_file() and again inside _mark_as_downloaded(success=True).
    Fixed by removing the increment from _mark_as_downloaded entirely.
- BUG FIX: download_attempts/last_attempted_at are incremented ONCE per call to
    download_single_file() (one per cron-run encounter of a file_id), not once per
    inner HTTP retry. Incrementing per inner retry let a single run (FILES_MAX_RETRIES=5)
    burn through most of MAX_TOTAL_ATTEMPTS by itself, collapsing "10 weekly-spaced
    attempts" into ~2 actual cron runs.
"""

from __future__ import annotations

import os
import sys
import time
import random
import logging
import argparse
import threading
from datetime import datetime
from pathlib import Path
from typing import Optional, Tuple

import psycopg2
import requests
import colorlog

# Ensure the repo root (where env_utils.py lives) is on sys.path so this
# module can be imported regardless of the working directory.
_REPO_ROOT = Path(__file__).resolve().parents[3]  # inner-pkg/ -> outer-pkg/ -> etl-files/ -> repo root
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from env_utils import first_env, get_bool_env, get_int_env

# Allow running this file directly as a script as well as via `python -m`.
CURRENT_DIR = Path(__file__).resolve().parent
PARENT_DIR = CURRENT_DIR.parent
PARENT_DIR_STR = str(PARENT_DIR)
if PARENT_DIR_STR not in sys.path:
    sys.path.insert(0, PARENT_DIR_STR)

from config import DB_CONFIG, API_CONFIG, LOG_CONFIG
# Absolute (not relative) import so this still works when main.py is run as
# a direct script, not only via `python -m etl_files_media_server.main`.
from etl_files_media_server.object_store import IterStream, assert_v2_key, get_object_store
from etl_files_media_server.error_classification import classify_status_code


# -----------------------------------------------------------------------------
# Constants & configuration
# -----------------------------------------------------------------------------

# Table name for files metadata
FILES_TABLE = first_env("FILES_TABLE", default="files")

# MinIO bucket objects are uploaded to (same bucket DOPAMS-BE reads for
# serving files). Credentials/endpoint are read by object_store.ObjectStore.
MINIO_BUCKET = first_env("MINIO_BUCKET", default="files")

# Files API rate limit - read from env so .env controls it without a code change.
# Default 5 RPM → 12 s per request slot.
FILES_API_MAX_RPM = get_int_env("FILES_API_MAX_RPM", 5)
SECONDS_PER_REQUEST = 60.0 / max(1, FILES_API_MAX_RPM)

# Hard cap to avoid retrying permanently bad file_ids forever across runs.
MAX_TOTAL_ATTEMPTS = get_int_env("FILES_MAX_TOTAL_ATTEMPTS", 10)

# A file that failed is not retried again until this many days have passed,
# even though the downloader itself now runs daily via cron -- otherwise a
# transient/AUTH failure would get hammered once a day instead of being
# given real time to resolve itself (a credential fix, a source outage
# clearing up). Combined with MAX_TOTAL_ATTEMPTS=10, a file gets roughly
# 10 weekly-spaced chances before fetch_files_rows() stops surfacing it at
# all; stuck_files_report.py is what finds it after that.
RETRY_COOLDOWN_DAYS = get_int_env("FILES_RETRY_COOLDOWN_DAYS", 7)

# By default, do not requeue terminal failures (PERMANENT:*).
RETRY_PERMANENT_ERRORS = get_bool_env("FILES_RETRY_PERMANENT_ERRORS", False)

# -----------------------------------------------------------------------------
# Logging setup
# -----------------------------------------------------------------------------

def setup_logger() -> logging.Logger:
    """Configure console + file logging for etl_files_media_server."""
    logger = colorlog.getLogger("etl-files-media-server")
    logger.setLevel(LOG_CONFIG.get("level", "INFO").upper())

    if logger.handlers:
        return logger

    os.makedirs("logs", exist_ok=True)
    timestamp = time.strftime("%Y%m%d_%H%M%S")
    log_file = f"logs/files_media_server_etl_{timestamp}.log"

    console_handler = colorlog.StreamHandler()
    console_handler.setFormatter(
        colorlog.ColoredFormatter(
            LOG_CONFIG["format"],
            datefmt=LOG_CONFIG["date_format"],
            log_colors={
                "DEBUG": "cyan",
                "INFO": "green",
                "WARNING": "yellow",
                "ERROR": "red",
                "CRITICAL": "red,bg_white",
            },
        )
    )

    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_formatter = logging.Formatter(
        fmt="%(asctime)s - %(levelname)s - %(message)s",
        datefmt=LOG_CONFIG["date_format"],
    )
    file_handler.setFormatter(file_formatter)

    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

    logger.info(f"📝 Files Media Server ETL log file: {log_file}")
    return logger


logger = setup_logger()


# -----------------------------------------------------------------------------
# Helper functions
# -----------------------------------------------------------------------------

def build_files_base_url() -> str:
    """
    Determine the base URL for the files API.
    Uses API_CONFIG['files_url'] if present, otherwise falls back to
    API_CONFIG['base_url'] + '/files'.
    """
    files_base = API_CONFIG.get("files_url")
    if files_base:
        return files_base.rstrip("/")
    return f"{API_CONFIG['base_url'].rstrip('/')}/files"


FILES_BASE_URL = build_files_base_url()


def map_destination_subdir(source_type: str, source_field: str) -> Optional[str]:
    """
    Map (source_type, source_field) to the MinIO object key's folder prefix
    (first path segment(s)).
    Returns None if the combination is unsupported and should be skipped.

    NOTE: source_field is normalised to UPPER CASE before comparison, so the DB
    enum value 'uploadChargeSheet' is correctly matched as 'UPLOADCHARGESHEET'.
    """
    source_type = (source_type or "").lower()
    source_field = (source_field or "").upper()

    if source_type == "crime" and source_field == "FIR_COPY":
        return "crimes"

    # Backward-compatibility: some historical rows use crime/MEDIA.
    if source_type == "crime" and source_field == "MEDIA":
        return "crimes"

    if source_type == "person" and source_field == "IDENTITY_DETAILS":
        return os.path.join("person", "identitydetails")

    if source_type == "person" and source_field == "MEDIA":
        return os.path.join("person", "media")

    if source_type == "property" and source_field == "MEDIA":
        return "property"

    if source_type == "interrogation" and source_field == "MEDIA":
        return os.path.join("interrogations", "media")

    if source_type == "interrogation" and source_field == "INTERROGATION_REPORT":
        return os.path.join("interrogations", "interrogationreport")

    if source_type == "interrogation" and source_field == "DOPAMS_DATA":
        return os.path.join("interrogations", "dopamsdata")

    if source_type == "mo_seizures" and source_field == "MO_MEDIA":
        return "mo_seizures"

    # DB enum stores 'uploadChargeSheet'; .upper() makes this 'UPLOADCHARGESHEET'
    if source_type == "chargesheets" and source_field == "UPLOADCHARGESHEET":
        return "chargesheets"

    if source_type == "case_property" and source_field == "MEDIA":
        return "fsl_case_property"

    return None


def extension_from_response(resp: requests.Response) -> str:
    """
    Determine file extension from HTTP response.
    Priority: Content-Type header → Content-Disposition filename → fallback '.pdf'
    """
    content_type = resp.headers.get("Content-Type", "").split(";")[0].strip().lower()
    if content_type:
        if content_type == "application/pdf":
            return ".pdf"
        if content_type in ("image/jpeg", "image/jpg"):
            return ".jpg"
        if content_type == "image/png":
            return ".png"
        if content_type == "image/gif":
            return ".gif"
        if content_type in ("video/mp4", "application/mp4"):
            return ".mp4"
        if content_type == "image/webp":
            return ".webp"

    cd = resp.headers.get("Content-Disposition", "")
    if "filename=" in cd:
        filename_part = cd.split("filename=", 1)[1].strip().strip('"').strip("'")
        if "." in filename_part:
            ext = "." + filename_part.rsplit(".", 1)[1]
            if len(ext) <= 10:
                return ext

    return ".pdf"


def build_object_key(file_id: str, source_type: str, source_field: str, resp: requests.Response) -> Optional[str]:
    """
    Build the MinIO object key for a file: <subdir>/<file_id><ext>.
    Returns None if the (source_type, source_field) combination is unsupported.
    """
    subdir = map_destination_subdir(source_type, source_field)
    if subdir is None:
        return None

    ext = extension_from_response(resp)
    key = f"{subdir}/{file_id}{ext}".replace(os.sep, "/")
    assert_v2_key(key)
    return key


# -----------------------------------------------------------------------------
# Core ETL class
# -----------------------------------------------------------------------------

class FilesMediaServerETL:
    """ETL process to download files from the source API and upload them to MinIO."""

    def __init__(self, repair: bool = False) -> None:
        self.db_conn: Optional[psycopg2.extensions.connection] = None
        self.db_cursor: Optional[psycopg2.extensions.cursor] = None
        self.repair = repair
        # Strict global API pacing gate: every HEAD/GET must pass through this.
        # This prevents bursts even in fast sequential code paths.
        self._api_rate_lock = threading.Lock()
        self._last_api_request_ts = 0.0
        self.stats = {
            "total_rows": 0,
            "total_with_file_id": 0,
            "total_processed": 0,
            "downloaded": 0,
            "failed": 0,
            "skipped_no_mapping": 0,
            "skipped_null_file_id": 0,
            "skipped_already_downloaded": 0,
            "skipped_exists_in_minio": 0,
            "resumed_from": None,
        }
        # Batch DB updates to reduce commit overhead
        self._pending_db_updates = []
        self._DB_BATCH_SIZE = 50

    # -------------------------------------------------------------------------
    # DB helpers
    # -------------------------------------------------------------------------

    def connect_db(self) -> bool:
        """Connect to PostgreSQL using DB_CONFIG."""
        try:
            self.db_conn = psycopg2.connect(**DB_CONFIG)
            self.db_cursor = self.db_conn.cursor()
            logger.info(f"✅ Connected to database: {DB_CONFIG['dbname']}")
            return True
        except Exception as exc:
            logger.error(f"❌ Database connection failed: {exc}")
            return False

    def close_db(self) -> None:
        """Close DB cursor and connection."""
        if self.db_cursor:
            self.db_cursor.close()
        if self.db_conn:
            self.db_conn.close()
        logger.info("Database connection closed")

    def _flush_pending_db_updates(self) -> None:
        """Batch flush all pending DB status updates and commit once."""
        if not self._pending_db_updates:
            return
        try:
            for file_id, success, error_msg in self._pending_db_updates:
                if success:
                    self.db_cursor.execute(
                        f"UPDATE {FILES_TABLE} "
                        "SET is_downloaded=TRUE, downloaded_at=CURRENT_TIMESTAMP, download_error=NULL "
                        "WHERE file_id=%s",
                        (file_id,)
                    )
                else:
                    self.db_cursor.execute(
                        f"UPDATE {FILES_TABLE} "
                        "SET is_downloaded=FALSE, download_error=%s "
                        "WHERE file_id=%s",
                        (error_msg or "Download failed", file_id)
                    )
            self.db_conn.commit()
            logger.info(f"💾 Flushed {len(self._pending_db_updates)} DB status updates")
            self._pending_db_updates.clear()
        except Exception as exc:
            logger.error(f"❌ Failed to flush DB updates: {exc}")
            self.db_conn.rollback()

    def ensure_download_tracking_columns(self) -> bool:
        """
        Check if download tracking columns exist, if not add them.
        Returns True if columns exist or were successfully added, False otherwise.
        """
        try:
            check_sql = """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_name = %s
                  AND column_name IN ('downloaded_at', 'is_downloaded', 'download_error', 'download_attempts', 'created_at', 'last_attempted_at')
            """
            self.db_cursor.execute(check_sql, (FILES_TABLE,))
            existing_columns = {row[0] for row in self.db_cursor.fetchall()}

            required_columns = {
                'downloaded_at': 'TIMESTAMP',
                'is_downloaded': 'BOOLEAN DEFAULT FALSE',
                'download_error': 'TEXT',
                'download_attempts': 'INTEGER DEFAULT 0',
                'created_at': 'TIMESTAMP DEFAULT CURRENT_TIMESTAMP',
                'last_attempted_at': 'TIMESTAMP',
            }

            missing_columns = set(required_columns.keys()) - existing_columns

            if not missing_columns:
                logger.info("✅ Download tracking columns already exist")
            else:
                logger.info(f"📝 Adding missing download tracking columns: {', '.join(missing_columns)}")
                for col_name, col_def in required_columns.items():
                    if col_name not in existing_columns:
                        alter_sql = f"ALTER TABLE {FILES_TABLE} ADD COLUMN IF NOT EXISTS {col_name} {col_def}"
                        self.db_cursor.execute(alter_sql)
                        logger.info(f"  ✓ Added column: {col_name}")

                if 'created_at' in missing_columns:
                    logger.info("  📝 Backfilling created_at for existing records...")
                    backfill_sql = f"UPDATE {FILES_TABLE} SET created_at = CURRENT_TIMESTAMP WHERE created_at IS NULL"
                    self.db_cursor.execute(backfill_sql)
                    logger.info(f"  ✓ Backfilled created_at for existing records")

            index_sqls = [
                f"CREATE INDEX IF NOT EXISTS idx_files_is_downloaded ON {FILES_TABLE}(is_downloaded) WHERE is_downloaded = TRUE",
                f"CREATE INDEX IF NOT EXISTS idx_files_downloaded_at ON {FILES_TABLE}(downloaded_at) WHERE downloaded_at IS NOT NULL",
                f"CREATE INDEX IF NOT EXISTS idx_files_created_at ON {FILES_TABLE}(created_at)",
                f"CREATE INDEX IF NOT EXISTS idx_files_source_type_created ON {FILES_TABLE}(source_type, created_at)",
                f"CREATE INDEX IF NOT EXISTS idx_files_last_attempted_at ON {FILES_TABLE}(last_attempted_at) WHERE last_attempted_at IS NOT NULL",
            ]

            for index_sql in index_sqls:
                self.db_cursor.execute(index_sql)

            self.db_conn.commit()
            logger.info("✅ Download tracking columns and indexes created successfully")
            return True

        except Exception as exc:
            logger.error(f"❌ Failed to ensure download tracking columns: {exc}")
            self.db_conn.rollback()
            return False

    def get_last_processed_date_per_source_type(self) -> dict:
        """
        Get the last processed date per source_type (for informational logging only).
        """
        try:
            sql = f"""
                SELECT
                    source_type,
                    MAX(downloaded_at) as last_downloaded_date
                FROM {FILES_TABLE}
                WHERE is_downloaded = TRUE
                  AND downloaded_at IS NOT NULL
                GROUP BY source_type
            """
            self.db_cursor.execute(sql)
            results = self.db_cursor.fetchall()
            return {row[0]: row[1] for row in results}
        except Exception as exc:
            logger.warning(f"⚠️  Could not determine last processed dates: {exc}")
            return {}

    def fetch_files_rows(self, resume_from_date_per_source: Optional[dict] = None):
        """
        Fetch rows from FILES_TABLE that need to be downloaded.

        Downloads ALL files where is_downloaded IS FALSE OR downloaded_at IS NULL.
        Files that succeeded (is_downloaded = TRUE) are automatically skipped.
        Processing order: newest files first (ORDER BY created_at DESC).
        """
        conditions = [
            "file_id IS NOT NULL",
            "has_field IS TRUE",
            "is_empty IS FALSE"
        ]
        query_params = []
        
        if not self.repair:
            conditions.append("(is_downloaded IS FALSE OR downloaded_at IS NULL)")
            conditions.append("(download_attempts IS NULL OR download_attempts < %s)")
            query_params.append(MAX_TOTAL_ATTEMPTS)
            # Weekly retry cooldown: a file that was attempted (succeeded or
            # not -- this only matters for the not-downloaded rows this query
            # already selects) is not retried again until RETRY_COOLDOWN_DAYS
            # have passed. NULL means "never attempted", which must stay
            # eligible immediately -- this is what lets brand-new rows
            # download the same day they appear despite the cooldown.
            conditions.append("(last_attempted_at IS NULL OR last_attempted_at <= NOW() - INTERVAL '1 day' * %s)")
            query_params.append(RETRY_COOLDOWN_DAYS)
            if not RETRY_PERMANENT_ERRORS:
                conditions.append("(download_error IS NULL OR download_error NOT LIKE 'PERMANENT:%%')")

        logger.info(f"📥 Fetching file metadata from table: {FILES_TABLE}")
        if self.repair:
            logger.info("   🔧 REPAIR MODE: Fetching ALL files with file_id (including those marked as downloaded)")
        else:
            logger.info("   🔄 Downloading files where: is_downloaded IS FALSE OR downloaded_at IS NULL")
        logger.info("   📌 Processing order: newest files first (created_at DESC)")

        sql = f"""
            SELECT source_type, source_field, file_id
            FROM {FILES_TABLE}
            WHERE {' AND '.join(conditions)}
            ORDER BY 
                CASE 
                    WHEN source_type = 'crime' THEN 1
                    WHEN source_type = 'chargesheets' THEN 2
                    WHEN source_type = 'interrogation' THEN 3
                    ELSE 4
                END,
                created_at DESC NULLS LAST, 
                file_id
        """
        self.db_cursor.execute(sql, tuple(query_params))

        if resume_from_date_per_source:
            logger.info("   📅 Last download dates per source_type (for reference):")
            for source_type, resume_date in sorted(resume_from_date_per_source.items()):
                if resume_date:
                    logger.info(f"      - {source_type}: last downloaded on {resume_date}")
                else:
                    logger.info(f"      - {source_type}: no previous downloads")

        rows = self.db_cursor.fetchall()

        if rows:
            stats_sql = f"""
                SELECT
                    COUNT(*) as total_count,
                    COUNT(CASE WHEN is_downloaded IS NULL THEN 1 END) as never_attempted,
                    COUNT(CASE WHEN is_downloaded IS FALSE THEN 1 END) as previously_failed,
                    MAX(created_at) as newest_date,
                    MIN(created_at) as oldest_date
                FROM {FILES_TABLE}
                WHERE {' AND '.join(conditions)}
            """
            self.db_cursor.execute(stats_sql, tuple(query_params))
            stats = self.db_cursor.fetchone()

            if stats and stats[0]:
                total_count = stats[0]
                never_attempted = stats[1] or 0
                previously_failed = stats[2] or 0
                newest = stats[3].strftime('%Y-%m-%d %H:%M:%S') if stats[3] else 'N/A'
                oldest = stats[4].strftime('%Y-%m-%d %H:%M:%S') if stats[4] else 'N/A'

                logger.info(f"   📊 Download statistics:")
                logger.info(f"      - Total files to download: {total_count}")
                logger.info(f"      - Never attempted: {never_attempted}")
                logger.info(f"      - Previously failed (will retry): {previously_failed}")
                logger.info(f"      - Max total attempts allowed per file_id: {MAX_TOTAL_ATTEMPTS}")
                logger.info(f"      - Retry cooldown between attempts: {RETRY_COOLDOWN_DAYS} day(s)")
                logger.info(f"      - Date range: {newest} (newest) → {oldest} (oldest)")

        by_source_type = {}
        for row in rows:
            source_type = row[0]
            if source_type not in by_source_type:
                by_source_type[source_type] = 0
            by_source_type[source_type] += 1

        if by_source_type:
            logger.info("   📊 Files to download by source_type (processing newest first):")
            for source_type, count in sorted(by_source_type.items()):
                logger.info(f"      - {source_type}: {count} files")
        else:
            logger.info("   ✅ No files to download - all files are already downloaded!")

        self.stats["total_rows"] = len(rows)
        logger.info(f"Found {len(rows)} files to download (undownloaded or previously failed)")
        return rows

    # -------------------------------------------------------------------------
    # HTTP / download helpers
    # -------------------------------------------------------------------------

    def _wait_for_request_slot(self) -> None:
        """
        Token-bucket rate limiter with jitter.

        Enforced before EVERY outbound GET call. Jitter (±10 % of the slot
        interval) prevents synchronized bursts when multiple sequential
        requests finish close together.
        """
        with self._api_rate_lock:
            jitter = random.uniform(-0.1, 0.1) * SECONDS_PER_REQUEST
            now = time.time()
            wait_for = (self._last_api_request_ts + SECONDS_PER_REQUEST + jitter) - now
            if wait_for > 0:
                time.sleep(wait_for)
            self._last_api_request_ts = time.time()

    def build_file_url(self, file_id: str) -> str:
        """Build the files API URL for a given file_id."""
        return f"{FILES_BASE_URL}/{file_id}"

    @staticmethod
    def _exponential_backoff_seconds(attempt: int, retry_after_header: Optional[str] = None) -> float:
        """
        Exponential backoff with jitter, shared by every transient-failure
        path (HTTP 429/5xx, unknown status, timeout, connection error) so
        backoff behavior is consistent regardless of *why* the attempt
        failed. Honors Retry-After when the source API sends one.
        Base: 2^attempt * SECONDS_PER_REQUEST, jitter +/- 25%.
        """
        if retry_after_header:
            try:
                base_sleep = float(retry_after_header)
            except ValueError:
                base_sleep = (2 ** attempt) * SECONDS_PER_REQUEST
        else:
            base_sleep = (2 ** attempt) * SECONDS_PER_REQUEST
        jitter = random.uniform(-0.25, 0.25) * base_sleep
        return max(SECONDS_PER_REQUEST, base_sleep + jitter)

    def _find_existing_object(self, file_id: str, source_type: str, source_field: str) -> Optional[Tuple[str, int]]:
        """
        Check whether this file_id is already uploaded to MinIO WITHOUT
        hitting the source API. A ListObjectsV2(Prefix=...) call takes the
        place of the old os.listdir()-based disk scan.

        Returns (key, size) if a non-empty object exists, else None.
        """
        subdir = map_destination_subdir(source_type, source_field)
        if subdir is None:
            return None
        prefix = f"{subdir}/{file_id}.".replace(os.sep, "/")
        return get_object_store().find_by_prefix(prefix)

    def download_single_file(
        self,
        file_id: str,
        source_type: str,
        source_field: str,
    ) -> bool:
        """
        Download a single file by its metadata.

        MinIO-first existence check (no source-API HEAD request) → one GET
        per new file. download_attempts/last_attempted_at are incremented
        ONCE per call to this method (i.e. once per cron-run encounter of
        this file_id) -- NOT once per inner HTTP retry below. The inner
        `for attempt in range(1, max_retries+1)` loop handles a transient
        blip within a single run (its own short exponential backoff, done
        in minutes); MAX_TOTAL_ATTEMPTS/RETRY_COOLDOWN_DAYS gate a different,
        longer-horizon concern -- how many separate days/weeks we keep
        coming back to a file that keeps failing. Incrementing inside the
        inner loop would let one run burn through most of the "10 max
        attempts" budget by itself (5 inner retries/run * 2 runs = 10),
        collapsing "10 weekly attempts" into roughly 2.
        """
        # --- Fast path: already in MinIO (zero source-API cost) ---
        existing = self._find_existing_object(file_id, source_type, source_field)
        if existing:
            existing_key, existing_size = existing
            logger.info(
                f"⏭️  File already exists in MinIO for file_id={file_id}: "
                f"key={existing_key}, size={existing_size} bytes (skipping download)"
            )
            self._mark_as_downloaded(file_id, success=True)
            self.stats["skipped_exists_in_minio"] += 1
            return True

        url = self.build_file_url(file_id)
        headers = {"x-api-key": API_CONFIG["api_key"]}
        max_retries = int(API_CONFIG.get("max_retries", 3))
        last_status_code: Optional[int] = None
        last_error_detail: Optional[str] = None

        # FIX: incremented ONCE per outer call, not once per inner attempt
        # (see the docstring above) -- _mark_as_downloaded() still never
        # touches this column, so there is exactly one write site.
        try:
            increment_sql = f"""
                UPDATE {FILES_TABLE}
                SET download_attempts = COALESCE(download_attempts, 0) + 1,
                    last_attempted_at = CURRENT_TIMESTAMP
                WHERE file_id = %s
            """
            self.db_cursor.execute(increment_sql, (file_id,))
            self.db_conn.commit()
        except Exception as exc:
            logger.warning(f"⚠️  Failed to increment download_attempts for file_id={file_id}: {exc}")
            self.db_conn.rollback()

        for attempt in range(1, max_retries + 1):
            start_time = time.time()

            try:
                logger.info(
                    f"⬇️  Downloading file_id={file_id} "
                    f"(source_type={source_type}, source_field={source_field}) "
                    f"from {url} (attempt {attempt}/{max_retries})"
                )
                # Enforce strict request pacing for every GET call.
                self._wait_for_request_slot()
                with requests.get(
                    url,
                    headers=headers,
                    timeout=API_CONFIG["timeout"],
                    stream=True,
                ) as resp:
                    if resp.status_code == 200:
                        key = build_object_key(
                            file_id=file_id,
                            source_type=source_type,
                            source_field=source_field,
                            resp=resp,
                        )

                        if key is None:
                            logger.warning(
                                f"⚠️  No destination mapping for "
                                f"(source_type={source_type}, source_field={source_field}); "
                                f"skipping file_id={file_id}"
                            )
                            self.stats["skipped_no_mapping"] += 1
                            self._mark_as_downloaded(
                                file_id,
                                success=False,
                                error_msg=(
                                    f"PERMANENT: No destination mapping for "
                                    f"source_type={source_type}, source_field={source_field}"
                                ),
                            )
                            self._respect_rate_limit(start_time)
                            return False

                        store = get_object_store()
                        exists, existing_size = store.object_exists(key)
                        if exists and existing_size > 0:
                            logger.info(
                                f"⏭️  Object already exists in MinIO for file_id={file_id}: "
                                f"key={key}, size={existing_size} bytes (skipping download)"
                            )
                            self._mark_as_downloaded(file_id, success=True)
                            self.stats["skipped_exists_in_minio"] += 1
                            self._respect_rate_limit(start_time)
                            return True

                        content_length_header = resp.headers.get("content-length")
                        expected_size = (
                            int(content_length_header)
                            if content_length_header and content_length_header.isdigit() and int(content_length_header) > 0
                            else None
                        )
                        stream = IterStream(resp.iter_content(chunk_size=65536))
                        upload = store.upload_and_confirm(
                            key,
                            stream,
                            content_type=resp.headers.get("Content-Type"),
                            expected_size=expected_size,
                        )

                        if not upload.ok:
                            store.delete_object(key)  # best-effort cleanup of any partial object
                            logger.error(
                                f"❌ Upload to MinIO failed for file_id={file_id} key={key}: "
                                f"{upload.error} (attempt {attempt}/{max_retries})"
                            )
                            if attempt < max_retries:
                                sleep_for = SECONDS_PER_REQUEST * attempt
                                self._respect_rate_limit(start_time, extra_sleep=sleep_for)
                                continue
                            raise RuntimeError(f"Upload to MinIO failed for {file_id} key={key}: {upload.error}")

                        logger.info(
                            f"✅ Downloaded file_id={file_id}, uploaded to MinIO key={key}, "
                            f"size={upload.size} bytes"
                        )
                        self._mark_as_downloaded(file_id, success=True)
                        self.stats["downloaded"] += 1
                        self._respect_rate_limit(start_time)
                        return True

                    # --- Non-200: classify once, so retry/backoff and the
                    # final stored error always agree on what kind of
                    # failure this was. ---
                    category = classify_status_code(resp.status_code)
                    try:
                        error_body = resp.text[:200].replace("'", "''")
                    except Exception:
                        error_body = "Could not read response body"
                    last_status_code = resp.status_code
                    last_error_detail = f"HTTP {resp.status_code} - {error_body}"

                    if category in ("TRANSIENT", "UNKNOWN"):
                        if resp.status_code == 429:
                            logger.warning(
                                f"⚠️  HTTP 429 (Rate Limited) for file_id={file_id} "
                                f"(attempt {attempt}/{max_retries}) - will retry"
                            )
                        elif category == "UNKNOWN":
                            logger.warning(
                                f"⚠️  Unrecognized HTTP {resp.status_code} for file_id={file_id} "
                                f"(attempt {attempt}/{max_retries}) - treating as transient, will retry"
                            )
                        else:
                            logger.error(
                                f"❌ HTTP {resp.status_code} while downloading file_id={file_id} "
                                f"(attempt {attempt}/{max_retries})"
                            )

                        if attempt < max_retries:
                            retry_after_header = resp.headers.get("Retry-After")
                            if retry_after_header:
                                logger.info(f"⏳ Honouring Retry-After: {retry_after_header}s")
                            sleep_for = self._exponential_backoff_seconds(attempt, retry_after_header)
                            logger.info(f"⏳ Backing off for {sleep_for:.1f}s (exp+jitter) before retrying file_id={file_id}")
                            self._respect_rate_limit(start_time, extra_sleep=sleep_for)
                            continue
                        # Retries exhausted on a transient/unknown status --
                        # fall through to the classified catch-all below
                        # instead of returning here, so the stored error
                        # still says TRANSIENT/UNKNOWN with the real detail
                        # rather than a generic "Failed after N attempts".

                    else:
                        # PERMANENT or AUTH -- retrying this file_id in this
                        # run cannot help; stop immediately.
                        error_msg = f"{category}: {last_error_detail}"
                        if category == "AUTH":
                            logger.error(
                                f"❌ Authentication/authorization error (HTTP {resp.status_code}) "
                                f"for file_id={file_id} -- check API credentials; this is NOT "
                                f"a verdict on the file itself"
                            )
                        else:
                            logger.error(f"❌ {error_msg} for file_id={file_id}")

                        self._mark_as_downloaded(file_id, success=False, error_msg=error_msg)
                        self._respect_rate_limit(start_time)
                        self.stats["failed"] += 1
                        return False

            except requests.exceptions.Timeout:
                last_error_detail = "Timeout"
                logger.error(f"❌ Timeout while downloading file_id={file_id} (attempt {attempt}/{max_retries})")
                if attempt < max_retries:
                    sleep_for = self._exponential_backoff_seconds(attempt)
                    logger.info(f"⏳ Backing off for {sleep_for:.1f}s (exp+jitter) before retrying file_id={file_id}")
                    self._respect_rate_limit(start_time, extra_sleep=sleep_for)
                    continue
            except requests.exceptions.RequestException as exc:
                last_error_detail = f"{type(exc).__name__}: {exc}"
                logger.error(f"❌ Connection error while downloading file_id={file_id} (attempt {attempt}/{max_retries}): {exc}")
                if attempt < max_retries:
                    sleep_for = self._exponential_backoff_seconds(attempt)
                    logger.info(f"⏳ Backing off for {sleep_for:.1f}s (exp+jitter) before retrying file_id={file_id}")
                    self._respect_rate_limit(start_time, extra_sleep=sleep_for)
                    continue
            except Exception as exc:
                last_error_detail = f"{type(exc).__name__}: {exc}"
                logger.error(f"❌ Unexpected error while downloading file_id={file_id} (attempt {attempt}/{max_retries}): {exc}")
                if attempt < max_retries:
                    sleep_for = self._exponential_backoff_seconds(attempt)
                    logger.info(f"⏳ Backing off for {sleep_for:.1f}s (exp+jitter) before retrying file_id={file_id}")
                    self._respect_rate_limit(start_time, extra_sleep=sleep_for)
                    continue

            self._respect_rate_limit(start_time)
            break

        # Retries exhausted: every path that reaches here (transient/unknown
        # HTTP status, timeout, or connection/unexpected error) carries a
        # real classification and the last-seen detail, instead of the
        # previous generic, unclassified "Failed after N attempts".
        category = classify_status_code(last_status_code) if last_status_code is not None else "TRANSIENT"
        error_msg = f"{category}: Failed after {max_retries} attempts - last error: {last_error_detail or 'unknown'}"
        self._mark_as_downloaded(file_id, success=False, error_msg=error_msg)
        self.stats["failed"] += 1
        return False

    def _mark_as_downloaded(self, file_id: str, success: bool, error_msg: Optional[str] = None) -> None:
        """
        Buffer database update to mark file as downloaded or record error.
        Updates are batched and flushed every _DB_BATCH_SIZE records to reduce commits.

        FIX: download_attempts is NO LONGER incremented here. It is incremented
        once at the start of each attempt loop in download_single_file(), which
        gives an accurate count. The previous code incremented it here AND at
        the top of the loop, resulting in double-counting on success.

        Args:
            file_id: The file ID
            success: True if download succeeded, False if failed
            error_msg: Error message if download failed
        """
        self._pending_db_updates.append((file_id, success, error_msg))
        if len(self._pending_db_updates) >= self._DB_BATCH_SIZE:
            self._flush_pending_db_updates()

    @staticmethod
    def _respect_rate_limit(start_time: float, extra_sleep: float = 0.0) -> None:
        """
        Sleep enough to respect 10 RPM overall.
        Ensures at least SECONDS_PER_REQUEST between the start of this request
        and the next attempt. Adds optional extra_sleep for backoff / Retry-After.
        """
        elapsed = time.time() - start_time
        min_sleep = max(0.0, SECONDS_PER_REQUEST - elapsed)
        total_sleep = min_sleep + max(0.0, extra_sleep)
        if total_sleep > 0:
            time.sleep(total_sleep)

    # -------------------------------------------------------------------------
    # Main run
    # -------------------------------------------------------------------------

    def run(self) -> bool:
        logger.info("=" * 80)
        logger.info("🚀 DOPAMAS ETL - Files Media Server Downloader")
        logger.info("=" * 80)
        logger.info(f"Using FILES_TABLE={FILES_TABLE}")
        logger.info(f"Files base URL: {FILES_BASE_URL}")
        logger.info(f"MinIO bucket: {MINIO_BUCKET}")
        logger.info(f"Rate limit: {FILES_API_MAX_RPM} requests per minute")

        if not self.connect_db():
            logger.error("Failed to connect to database. Exiting.")
            return False

        try:
            get_object_store()  # fail fast if MinIO credentials aren't configured
        except Exception as exc:
            logger.error(f"❌ Failed to initialize MinIO object store: {exc}")
            self.close_db()
            return False

        try:
            logger.info("🔍 Checking for download tracking columns...")
            if not self.ensure_download_tracking_columns():
                logger.error("Failed to set up download tracking columns. Exiting.")
                return False

            logger.info("🔄 Running database vs MinIO sync before starting downloads...")
            try:
                from .sync_files_state import sync
                sync()
            except Exception as e:
                logger.error(f"⚠️  Sync script encountered an error: {e}. Proceeding anyway.")

            last_dates_per_source = self.get_last_processed_date_per_source_type()
            if last_dates_per_source:
                logger.info("📌 Last download dates per source_type (for reference):")
                for source_type, last_date in sorted(last_dates_per_source.items()):
                    logger.info(f"   - {source_type}: {last_date}")
            else:
                logger.info("📌 No previous downloads found - will download all files with file_ids")

            logger.info("🔄 Processing files in backwards order: newest files first, then older files")
            rows = self.fetch_files_rows(resume_from_date_per_source=last_dates_per_source)
            if not rows:
                logger.warning("No rows to process (all files already downloaded or no valid file_ids).")
                return True

            self.stats["total_with_file_id"] = len(rows)

            for idx, (source_type, source_field, file_id) in enumerate(rows, start=1):
                if not file_id:
                    self.stats["skipped_null_file_id"] += 1
                    logger.warning(
                        f"[{idx}/{len(rows)}] Skipping row with NULL file_id "
                        f"(source_type={source_type}, source_field={source_field})"
                    )
                    continue

                logger.info(
                    f"[{idx}/{len(rows)}] Processing file_id={file_id} "
                    f"(source_type={source_type}, source_field={source_field})"
                )
                self.stats["total_processed"] += 1
                success = self.download_single_file(
                    str(file_id), str(source_type), str(source_field)
                )

                if not success:
                    logger.error(
                        f"❌ Download failed for file_id={file_id} after all retries; "
                        f"moving to next file (will retry on next run if is_downloaded = FALSE)"
                    )

            logger.info("")
            logger.info("=" * 80)
            logger.info("📊 FILES MEDIA SERVER ETL SUMMARY")
            logger.info("=" * 80)
            logger.info(f"Total rows fetched: {self.stats['total_rows']}")
            logger.info(f"Rows with non-null file_id: {self.stats['total_with_file_id']}")
            logger.info(f"Total processed: {self.stats['total_processed']}")
            logger.info(f"Downloaded files: {self.stats['downloaded']}")
            logger.info(f"Failed downloads: {self.stats['failed']}")
            logger.info(f"Skipped (no mapping): {self.stats['skipped_no_mapping']}")
            logger.info(f"Skipped (NULL file_id in loop): {self.stats['skipped_null_file_id']}")
            logger.info(f"Skipped (already downloaded in DB): {self.stats['skipped_already_downloaded']}")
            logger.info(f"Skipped (exists in MinIO): {self.stats['skipped_exists_in_minio']}")
            if self.stats['resumed_from']:
                logger.info(f"Resumed from file_id: {self.stats['resumed_from']}")
            logger.info("=" * 80)

            # Flush any remaining pending DB updates
            self._flush_pending_db_updates()

            return True

        except KeyboardInterrupt:
            logger.warning("⚠️  Files Media Server ETL interrupted by user")
            return False
        except Exception as exc:
            logger.error(f"❌ Files Media Server ETL failed with error: {exc}")
            return False
        finally:
            self.close_db()


def main() -> None:
    parser = argparse.ArgumentParser(description="DOPAMAS ETL - Files Media Server Downloader")
    parser.add_argument("--repair", action="store_true", help="Repair mode: Check all files, including those marked as downloaded")
    parser.add_argument("--skip-sync", action="store_true", help="Skip sync validation after download")
    args = parser.parse_args()
    
    etl = FilesMediaServerETL(repair=args.repair)
    success = etl.run()
    
    # Run sync validation after download completes
    if success and not args.skip_sync:
        logger = logging.getLogger("etl-files-media-server")
        logger.info("\n" + "=" * 80)
        logger.info("🔄 STARTING FILES SYNC VALIDATION")
        logger.info("=" * 80)
        
        # Import and run sync to verify downloaded files exist on disk
        try:
            # Add etl-files directory to path to import official sync script
            # Path(__file__) is etl-files/etl_files_media_server/etl_files_media_server/main.py
            # PARENT_DIR is etl-files/etl_files_media_server/
            # PARENT_DIR.parent is etl-files/
            SYNC_SCRIPT_DIR = str(PARENT_DIR.parent)
            if SYNC_SCRIPT_DIR not in sys.path:
                sys.path.insert(0, SYNC_SCRIPT_DIR)

            from sync_files_state import run_sync
            sync_success = run_sync(logger=logger)
            if sync_success:
                logger.info("✅ Sync validation completed successfully")
            else:
                logger.warning("⚠️  Sync validation failed")
        except Exception as e:
            logger.error(f"⚠️  Sync validation encountered error: {e}")
            logger.warning("Downloader completed, but sync check failed. Check manually if needed.")
    
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()  
