"""
Persistent SQLite cache mapping Shipday order_id → AVS activityId.
Stored on the Render persistent disk mounted at /data.
Falls back to /tmp if /data is not available (local dev).
"""
import os
import sqlite3
import logging

logger = logging.getLogger(__name__)

_DB_PATH = "/data/order_cache.db" if os.path.isdir("/data") else "/tmp/order_cache.db"


def _get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(_DB_PATH)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS order_map ("
        "  shipday_order_id TEXT PRIMARY KEY,"
        "  activity_id      TEXT NOT NULL,"
        "  created_at       DATETIME DEFAULT CURRENT_TIMESTAMP"
        ")"
    )
    conn.commit()
    return conn


def store(shipday_order_id: str, activity_id: str) -> None:
    """Persist shipday_order_id → activity_id mapping."""
    try:
        with _get_conn() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO order_map (shipday_order_id, activity_id) VALUES (?, ?)",
                (str(shipday_order_id), str(activity_id)),
            )
        logger.info(f"[order_cache] Stored {shipday_order_id} → {activity_id}")
    except Exception as e:
        logger.error(f"[order_cache] Failed to store mapping: {e}")


def dump_all() -> list:
    """Return all (shipday_order_id, activity_id) pairs in the cache."""
    try:
        with _get_conn() as conn:
            rows = conn.execute(
                "SELECT shipday_order_id, activity_id FROM order_map ORDER BY created_at"
            ).fetchall()
        return [{"shipday_order_id": r[0], "activity_id": r[1]} for r in rows]
    except Exception as e:
        logger.error(f"[order_cache] Failed to dump all: {e}")
        return []


def lookup_by_activity_id(activity_id: str) -> str | None:
    """Return shipday_order_id for the given activity_id (customer_reference), or None if not found."""
    try:
        with _get_conn() as conn:
            row = conn.execute(
                "SELECT shipday_order_id FROM order_map WHERE activity_id = ? ORDER BY created_at DESC LIMIT 1",
                (str(activity_id),),
            ).fetchone()
        if row:
            logger.info(f"[order_cache] Found activity_id={activity_id} → {row[0]}")
            return row[0]
        logger.warning(f"[order_cache] No mapping for activity_id={activity_id}")
        return None
    except Exception as e:
        logger.error(f"[order_cache] Failed to lookup by activity_id: {e}")
        return None


def lookup(shipday_order_id: str) -> str | None:
    """Return activity_id for the given shipday_order_id, or None if not found."""
    try:
        with _get_conn() as conn:
            row = conn.execute(
                "SELECT activity_id FROM order_map WHERE shipday_order_id = ?",
                (str(shipday_order_id),),
            ).fetchone()
        if row:
            logger.info(f"[order_cache] Found {shipday_order_id} → {row[0]}")
            return row[0]
        logger.warning(f"[order_cache] No mapping for shipday_order_id={shipday_order_id}")
        return None
    except Exception as e:
        logger.error(f"[order_cache] Failed to lookup mapping: {e}")
        return None


# --- Raw AVS request samples -------------------------------------------------
# Keeps the most recent incoming AVS request bodies so we can inspect exactly
# which fields AVS sends. Stored on disk (not in memory) because gunicorn runs
# multiple workers. Capped at RAW_REQUEST_KEEP rows.
RAW_REQUEST_KEEP = 20


def _raw_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(_DB_PATH)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS avs_raw_requests ("
        "  id          INTEGER PRIMARY KEY AUTOINCREMENT,"
        "  reference   TEXT,"
        "  body        TEXT NOT NULL,"
        "  received_at DATETIME DEFAULT CURRENT_TIMESTAMP"
        ")"
    )
    return conn


def store_raw_request(reference: str, body: str) -> None:
    """Save one raw AVS request body and prune to the newest RAW_REQUEST_KEEP."""
    try:
        with _raw_conn() as conn:
            conn.execute(
                "INSERT INTO avs_raw_requests (reference, body) VALUES (?, ?)",
                (str(reference), body),
            )
            conn.execute(
                "DELETE FROM avs_raw_requests WHERE id NOT IN "
                "(SELECT id FROM avs_raw_requests ORDER BY id DESC LIMIT ?)",
                (RAW_REQUEST_KEEP,),
            )
    except Exception as e:
        logger.error(f"[order_cache] Failed to store raw AVS request: {e}")


def recent_raw_requests(limit: int = 5) -> list:
    """Return the newest raw AVS request bodies, newest first."""
    try:
        with _raw_conn() as conn:
            rows = conn.execute(
                "SELECT reference, body, received_at FROM avs_raw_requests ORDER BY id DESC LIMIT ?",
                (int(limit),),
            ).fetchall()
        return [{"reference": r[0], "body": r[1], "received_at": r[2]} for r in rows]
    except Exception as e:
        logger.error(f"[order_cache] Failed to read raw AVS requests: {e}")
        return []


# --- AVS submission log ------------------------------------------------------
# Permanent record of every result we send to AVS, so we can prove what was
# reported (Render logs only keep 30 days). Never pruned; rows are small.


def _submission_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(_DB_PATH)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS avs_submissions ("
        "  id                  INTEGER PRIMARY KEY AUTOINCREMENT,"
        "  activity_id         TEXT NOT NULL,"
        "  verification_status INTEGER,"
        "  success             INTEGER NOT NULL,"
        "  status_code         INTEGER,"
        "  response            TEXT,"
        "  submitted_at        DATETIME DEFAULT CURRENT_TIMESTAMP"
        ")"
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_avs_submissions_activity ON avs_submissions (activity_id)")
    return conn


def log_submission(activity_id: str, verification_status, success: bool,
                   status_code, response: str) -> None:
    """Record one AVS submission attempt (successful or not)."""
    try:
        with _submission_conn() as conn:
            conn.execute(
                "INSERT INTO avs_submissions (activity_id, verification_status, success, status_code, response) "
                "VALUES (?, ?, ?, ?, ?)",
                (str(activity_id), verification_status, 1 if success else 0, status_code, (response or "")[:2000]),
            )
    except Exception as e:
        logger.error(f"[order_cache] Failed to log AVS submission: {e}")


def submissions(activity_ids: list | None = None, since: str | None = None,
                until: str | None = None, limit: int = 500) -> list:
    """Return logged AVS submissions, newest first. Times are UTC 'YYYY-MM-DD HH:MM:SS'."""
    query = "SELECT activity_id, verification_status, success, status_code, response, submitted_at FROM avs_submissions"
    clauses, params = [], []
    if activity_ids:
        clauses.append(f"activity_id IN ({','.join('?' * len(activity_ids))})")
        params += [str(a) for a in activity_ids]
    if since:
        clauses.append("submitted_at >= ?")
        params.append(since)
    if until:
        clauses.append("submitted_at <= ?")
        params.append(until)
    if clauses:
        query += " WHERE " + " AND ".join(clauses)
    query += " ORDER BY id DESC LIMIT ?"
    params.append(int(limit))
    try:
        with _submission_conn() as conn:
            rows = conn.execute(query, params).fetchall()
        return [{"activity_id": r[0], "verification_status": r[1], "success": bool(r[2]),
                 "status_code": r[3], "response": r[4], "submitted_at": r[5]} for r in rows]
    except Exception as e:
        logger.error(f"[order_cache] Failed to read AVS submissions: {e}")
        return []
