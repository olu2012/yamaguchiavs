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
    # Added 2026-12-29: the result sent (media bytes stripped), for the status endpoint
    columns = {row[1] for row in conn.execute("PRAGMA table_info(avs_submissions)")}
    if "payload" not in columns:
        conn.execute("ALTER TABLE avs_submissions ADD COLUMN payload TEXT")
    return conn


def log_submission(activity_id: str, verification_status, success: bool,
                   status_code, response: str, payload: str | None = None) -> None:
    """Record one AVS submission attempt (successful or not).

    payload is the JSON result we sent, with media bytes removed.
    """
    try:
        with _submission_conn() as conn:
            conn.execute(
                "INSERT INTO avs_submissions (activity_id, verification_status, success, status_code, response, payload) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (str(activity_id), verification_status, 1 if success else 0, status_code,
                 (response or "")[:2000], payload),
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


def submission_summary(activity_ids: list) -> dict:
    """Per activity ID: whether any attempt succeeded, how many failed, and the latest attempt time.

    IDs with no logged attempts are left out of the result.
    """
    summary = {}
    if not activity_ids:
        return summary
    try:
        with _submission_conn() as conn:
            for i in range(0, len(activity_ids), 500):
                chunk = [str(a) for a in activity_ids[i:i + 500]]
                rows = conn.execute(
                    "SELECT activity_id, MAX(success), SUM(CASE WHEN success = 0 THEN 1 ELSE 0 END), "
                    "MAX(submitted_at) FROM avs_submissions "
                    f"WHERE activity_id IN ({','.join('?' * len(chunk))}) GROUP BY activity_id",
                    chunk,
                ).fetchall()
                for r in rows:
                    summary[r[0]] = {"succeeded": bool(r[1]), "failed_attempts": r[2] or 0,
                                     "last_attempt": r[3]}
    except Exception as e:
        logger.error(f"[order_cache] Failed to summarise AVS submissions: {e}")
    return summary


# --- Sweep lease -------------------------------------------------------------
# gunicorn runs several workers, each with its own sweep thread. A worker may
# only run the sweep after claiming it here; the UPDATE is atomic in SQLite, so
# exactly one worker wins each interval.


def _lease_conn(name: str) -> sqlite3.Connection:
    conn = sqlite3.connect(_DB_PATH, timeout=30)
    with conn:
        conn.execute("CREATE TABLE IF NOT EXISTS sweep_state (name TEXT PRIMARY KEY, last_run DATETIME)")
        conn.execute("INSERT OR IGNORE INTO sweep_state (name, last_run) VALUES (?, '2000-01-01 00:00:00')",
                     (name,))
    return conn


def _sweep_conn() -> sqlite3.Connection:
    return _lease_conn("avs")


def claim_lease(name: str, interval_minutes: int) -> bool:
    """Return True if this caller may take the named job now (nobody touched it in the interval)."""
    try:
        conn = _lease_conn(name)
        try:
            with conn:
                cur = conn.execute(
                    "UPDATE sweep_state SET last_run = datetime('now') "
                    "WHERE name = ? AND last_run <= datetime('now', ?)",
                    (name, f"-{int(interval_minutes)} minutes"),
                )
            return cur.rowcount == 1
        finally:
            conn.close()
    except Exception as e:
        logger.error(f"[order_cache] Failed to claim lease {name}: {e}")
        return False


def touch_lease(name: str) -> None:
    """Mark the named job as still running, so no other worker claims it mid-run."""
    try:
        conn = _lease_conn(name)
        try:
            with conn:
                conn.execute("UPDATE sweep_state SET last_run = datetime('now') WHERE name = ?", (name,))
        finally:
            conn.close()
    except Exception as e:
        logger.error(f"[order_cache] Failed to touch lease {name}: {e}")


def claim_sweep(interval_minutes: int) -> bool:
    """Return True if this caller may run the sweep now (none ran in the last interval)."""
    return claim_lease("avs", interval_minutes)


def touch_sweep() -> None:
    """Mark the sweep as still running, so no other worker claims it mid-run."""
    touch_lease("avs")


SWEEP_REPORT_KEEP = 20


def save_sweep_report(report_json: str) -> None:
    """Keep the newest SWEEP_REPORT_KEEP sweep reports (JSON text)."""
    try:
        conn = sqlite3.connect(_DB_PATH, timeout=30)
        try:
            with conn:
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS sweep_reports ("
                    "  id INTEGER PRIMARY KEY AUTOINCREMENT, report TEXT NOT NULL,"
                    "  finished_at DATETIME DEFAULT CURRENT_TIMESTAMP)"
                )
                conn.execute("INSERT INTO sweep_reports (report) VALUES (?)", (report_json,))
                conn.execute(
                    "DELETE FROM sweep_reports WHERE id NOT IN "
                    "(SELECT id FROM sweep_reports ORDER BY id DESC LIMIT ?)", (SWEEP_REPORT_KEEP,)
                )
        finally:
            conn.close()
    except Exception as e:
        logger.error(f"[order_cache] Failed to save sweep report: {e}")


def recent_sweep_reports(limit: int = 1) -> list:
    """Newest sweep reports first: [{"report": <json text>, "finished_at": ...}]."""
    try:
        conn = sqlite3.connect(_DB_PATH, timeout=30)
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS sweep_reports ("
                "  id INTEGER PRIMARY KEY AUTOINCREMENT, report TEXT NOT NULL,"
                "  finished_at DATETIME DEFAULT CURRENT_TIMESTAMP)"
            )
            rows = conn.execute(
                "SELECT report, finished_at FROM sweep_reports ORDER BY id DESC LIMIT ?", (int(limit),)
            ).fetchall()
        finally:
            conn.close()
        return [{"report": r[0], "finished_at": r[1]} for r in rows]
    except Exception as e:
        logger.error(f"[order_cache] Failed to read sweep reports: {e}")
        return []



# --- Activities and bulk batches --------------------------------------------
# One row per AVS activity we accepted (bulk or single), so bulk records survive
# restarts until their Shipday order exists, and the status endpoint can answer
# for any activityId. A bulk batch and all its records are written in one
# transaction before the batch is acknowledged (AVS spec Part 3.4).
#
# activities.status: queued -> processing -> dispatched (Shipday order created)
#                    error (will retry) / failed (gave up) / rejected (invalid)


def _activity_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(_DB_PATH, timeout=30)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS bulk_batches ("
        "  batch_reference TEXT PRIMARY KEY,"
        "  vendor_id       TEXT,"
        "  request_id      TEXT NOT NULL,"
        "  payload_hash    TEXT NOT NULL,"
        "  record_count    INTEGER,"
        "  accepted        INTEGER,"
        "  rejected        INTEGER,"
        "  ack             TEXT NOT NULL,"
        "  received_at     DATETIME DEFAULT CURRENT_TIMESTAMP"
        ")"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS activities ("
        "  activity_id      TEXT PRIMARY KEY,"
        "  source           TEXT NOT NULL,"
        "  batch_reference  TEXT,"
        "  cif              TEXT,"
        "  customer_name    TEXT,"
        "  address          TEXT,"
        "  request          TEXT,"
        "  status           TEXT NOT NULL,"
        "  shipday_order_id TEXT,"
        "  attempts         INTEGER DEFAULT 0,"
        "  last_error       TEXT,"
        "  next_attempt_at  DATETIME DEFAULT CURRENT_TIMESTAMP,"
        "  created_at       DATETIME DEFAULT CURRENT_TIMESTAMP,"
        "  updated_at       DATETIME DEFAULT CURRENT_TIMESTAMP"
        ")"
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_activities_batch ON activities (batch_reference)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_activities_status ON activities (status, next_attempt_at)")
    return conn


def _chunks(values: list, size: int = 500):
    for i in range(0, len(values), size):
        yield values[i:i + size]


def get_bulk_batch(batch_reference: str) -> dict | None:
    """The stored batch row (with its original acknowledgement), or None."""
    conn = _activity_conn()
    try:
        row = conn.execute(
            "SELECT batch_reference, vendor_id, request_id, payload_hash, record_count, accepted, rejected, "
            "ack, received_at FROM bulk_batches WHERE batch_reference = ?", (str(batch_reference),)
        ).fetchone()
    finally:
        conn.close()
    if not row:
        return None
    keys = ("batch_reference", "vendor_id", "request_id", "payload_hash", "record_count", "accepted",
            "rejected", "ack", "received_at")
    return dict(zip(keys, row))


def known_activity_ids(activity_ids: list) -> set:
    """Which of these activity IDs we already hold (as an activity or a Shipday order)."""
    found = set()
    conn = _activity_conn()
    try:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS order_map (shipday_order_id TEXT PRIMARY KEY, "
            "activity_id TEXT NOT NULL, created_at DATETIME DEFAULT CURRENT_TIMESTAMP)"
        )
        for chunk in _chunks([str(a) for a in activity_ids]):
            marks = ",".join("?" * len(chunk))
            found.update(r[0] for r in conn.execute(
                f"SELECT activity_id FROM activities WHERE activity_id IN ({marks}) AND status != 'rejected'", chunk))
            found.update(r[0] for r in conn.execute(
                f"SELECT activity_id FROM order_map WHERE activity_id IN ({marks})", chunk))
    finally:
        conn.close()
    return found


def create_bulk_batch(batch: dict, records: list) -> None:
    """Save a batch and its accepted records in one transaction.

    batch: batch_reference, vendor_id, request_id, payload_hash, record_count, accepted, rejected, ack (JSON)
    records: dicts with activity_id, cif, customer_name, address, request (JSON)
    Raises sqlite3.IntegrityError if the batch reference (or an activity ID) already exists.
    """
    conn = _activity_conn()
    try:
        with conn:
            conn.execute(
                "INSERT INTO bulk_batches (batch_reference, vendor_id, request_id, payload_hash, record_count, "
                "accepted, rejected, ack) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (batch["batch_reference"], batch["vendor_id"], batch["request_id"], batch["payload_hash"],
                 batch["record_count"], batch["accepted"], batch["rejected"], batch["ack"]),
            )
            conn.executemany(
                "INSERT INTO activities (activity_id, source, batch_reference, cif, customer_name, address, "
                "request, status) VALUES (?, 'bulk', ?, ?, ?, ?, ?, 'queued')",
                [(r["activity_id"], batch["batch_reference"], r["cif"], r["customer_name"], r["address"],
                  r["request"]) for r in records],
            )
    finally:
        conn.close()


def record_single_activity(activity_id: str, cif: str, customer_name: str, address: str,
                           shipday_order_id) -> None:
    """Remember a single-submit activity (already dispatched to Shipday) for the status endpoint."""
    try:
        conn = _activity_conn()
        try:
            with conn:
                conn.execute(
                    "INSERT INTO activities (activity_id, source, cif, customer_name, address, status, "
                    "shipday_order_id) VALUES (?, 'single', ?, ?, ?, 'dispatched', ?) "
                    "ON CONFLICT(activity_id) DO UPDATE SET status = 'dispatched', "
                    "shipday_order_id = excluded.shipday_order_id, updated_at = datetime('now')",
                    (str(activity_id), cif, customer_name, address,
                     str(shipday_order_id) if shipday_order_id else None),
                )
        finally:
            conn.close()
    except Exception as e:
        logger.error(f"[order_cache] Failed to record activity {activity_id}: {e}")


def next_bulk_activity(stale_minutes: int = 15) -> dict | None:
    """Claim the oldest bulk activity due for Shipday dispatch, marking it processing.

    Rows stuck in processing longer than stale_minutes (a crash mid-dispatch) are due again.
    """
    conn = _activity_conn()
    try:
        with conn:
            row = conn.execute(
                "SELECT activity_id, request, attempts FROM activities "
                "WHERE source = 'bulk' AND ("
                "  (status IN ('queued', 'error') AND next_attempt_at <= datetime('now'))"
                "  OR (status = 'processing' AND updated_at <= datetime('now', ?))) "
                "ORDER BY created_at, rowid LIMIT 1",
                (f"-{int(stale_minutes)} minutes",),
            ).fetchone()
            if not row:
                return None
            conn.execute(
                "UPDATE activities SET status = 'processing', updated_at = datetime('now') WHERE activity_id = ?",
                (row[0],),
            )
        return {"activity_id": row[0], "request": row[1], "attempts": row[2] or 0}
    finally:
        conn.close()


def mark_activity(activity_id: str, status: str, shipday_order_id=None, error: str | None = None,
                  retry_in_minutes: int | None = None, count_attempt: bool = True) -> None:
    """Update an activity's dispatch status."""
    try:
        conn = _activity_conn()
        try:
            with conn:
                conn.execute(
                    "UPDATE activities SET status = ?, "
                    "shipday_order_id = COALESCE(?, shipday_order_id), last_error = ?, "
                    "attempts = attempts + ?, "
                    "next_attempt_at = datetime('now', ?), updated_at = datetime('now') "
                    "WHERE activity_id = ?",
                    (status, str(shipday_order_id) if shipday_order_id else None, (error or None) and error[:500],
                     1 if count_attempt else 0, f"+{int(retry_in_minutes or 0)} minutes", str(activity_id)),
                )
        finally:
            conn.close()
    except Exception as e:
        logger.error(f"[order_cache] Failed to mark activity {activity_id}: {e}")


def activities(activity_ids: list) -> dict:
    """activity_id -> stored activity row."""
    result = {}
    keys = ("activity_id", "source", "batch_reference", "cif", "customer_name", "address", "status",
            "shipday_order_id", "attempts", "last_error", "created_at", "updated_at")
    conn = _activity_conn()
    try:
        for chunk in _chunks([str(a) for a in activity_ids]):
            rows = conn.execute(
                f"SELECT {', '.join(keys)} FROM activities WHERE activity_id IN ({','.join('?' * len(chunk))})",
                chunk,
            ).fetchall()
            for r in rows:
                result[r[0]] = dict(zip(keys, r))
    finally:
        conn.close()
    return result


def batch_activity_counts(batch_reference: str) -> dict:
    """status -> count for one bulk batch."""
    conn = _activity_conn()
    try:
        rows = conn.execute(
            "SELECT status, COUNT(*) FROM activities WHERE batch_reference = ? GROUP BY status",
            (str(batch_reference),),
        ).fetchall()
    finally:
        conn.close()
    return {r[0]: r[1] for r in rows}


def batch_activities(batch_reference: str, statuses: list | None = None) -> list:
    """Activities of a batch (optionally only some statuses), oldest first."""
    query = ("SELECT activity_id, cif, status, shipday_order_id, attempts, last_error, updated_at "
             "FROM activities WHERE batch_reference = ?")
    params = [str(batch_reference)]
    if statuses:
        query += f" AND status IN ({','.join('?' * len(statuses))})"
        params += statuses
    conn = _activity_conn()
    try:
        rows = conn.execute(query + " ORDER BY rowid", params).fetchall()
    finally:
        conn.close()
    keys = ("activity_id", "cif", "status", "shipday_order_id", "attempts", "last_error", "updated_at")
    return [dict(zip(keys, r)) for r in rows]


def latest_successful_submissions(activity_ids: list) -> dict:
    """activity_id -> newest successful AVS submission (verification_status, payload, submitted_at)."""
    result = {}
    with _submission_conn() as conn:
        for chunk in _chunks([str(a) for a in activity_ids]):
            rows = conn.execute(
                "SELECT activity_id, verification_status, payload, submitted_at FROM avs_submissions "
                f"WHERE success = 1 AND activity_id IN ({','.join('?' * len(chunk))}) ORDER BY id",
                chunk,
            ).fetchall()
            for r in rows:  # ascending id, so the newest wins
                result[r[0]] = {"verification_status": r[1], "payload": r[2], "submitted_at": r[3]}
    return result


def order_map_activity_ids(activity_ids: list) -> set:
    """Which of these activity IDs have a Shipday order recorded in order_map."""
    found = set()
    with _get_conn() as conn:
        for chunk in _chunks([str(a) for a in activity_ids]):
            found.update(r[0] for r in conn.execute(
                f"SELECT activity_id FROM order_map WHERE activity_id IN ({','.join('?' * len(chunk))})", chunk))
    return found
