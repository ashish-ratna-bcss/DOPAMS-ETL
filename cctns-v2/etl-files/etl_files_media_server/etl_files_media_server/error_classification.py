"""Single source of truth for classifying file-download errors.

Used by main.py (to decide retry/backoff behavior on a fresh HTTP response)
and by the reporting scripts (reconciliation_report.py, stuck_files_report.py,
reprocess_permanent_errors.py) to interpret an already-stored download_error
string the same way, so "PERMANENT" means the same thing everywhere.

Categories:
  PERMANENT - the source will never return this file; retrying pointless
              (HTTP 400/404/410/422).
  AUTH      - credential/authorization problem. Not a verdict on this file --
              it means the API key or permissions are wrong, and every other
              in-flight request is probably failing the same way. Needs an
              operator, not a retry.
  TRANSIENT - this attempt failed for a reason that can change on its own
              (HTTP 429/5xx, timeout, connection error).
  UNKNOWN   - an HTTP status with no documented policy. Treated like
              TRANSIENT for retry purposes but kept distinct in reports so
              it isn't silently folded into "permanent" or "transient".
"""
from __future__ import annotations

from typing import Optional

PERMANENT_STATUS_CODES = {400, 404, 410, 422}
AUTH_STATUS_CODES = {401, 403}
EXPLICIT_TRANSIENT_STATUS_CODES = {429}

_CATEGORIES = ("PERMANENT", "AUTH", "TRANSIENT", "UNKNOWN")


def classify_status_code(status_code: int) -> str:
    """Classify a live HTTP status code into one of _CATEGORIES."""
    if status_code in PERMANENT_STATUS_CODES:
        return "PERMANENT"
    if status_code in AUTH_STATUS_CODES:
        return "AUTH"
    if status_code in EXPLICIT_TRANSIENT_STATUS_CODES or 500 <= status_code < 600:
        return "TRANSIENT"
    return "UNKNOWN"


def classify_stored_error(download_error: Optional[str]) -> str:
    """Classify an already-stored `download_error` string (for reports).

    Rows written before this classification existed (or by the legacy
    sync-reconciliation path) won't carry one of the known prefixes --
    those are reported as LEGACY_UNCLASSIFIED rather than guessed at.
    """
    if not download_error:
        return "NONE"
    for category in _CATEGORIES:
        if download_error.startswith(f"{category}:"):
            return category
    return "LEGACY_UNCLASSIFIED"
