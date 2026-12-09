"""
Fault-recorder dispatch service (录波派单服务).

Responsibilities:
  - /report    : ingest fault records (station_id, rec_seq, channel, peak_mv).
                 New record  -> unique dispatch_no, pushed to the *current* MQ.
                 Same station+seq, same params -> original dispatch_no (idempotent).
                 Same station+seq, other params -> 409 conflict.
  - /claim     : lease an order for `lease_ms`; issues a one-time lease_token.
                 Exclusive while the lease is valid.
  - /ack       : with a valid (unexpired, matching) token, store trip_level and
                 close the order. Stale/expired tokens are always rejected and
                 never mutate status or trip_level.
  - /cutover   : flip the active queue (old -> new) without stopping writes and
                 without losing in-flight orders; drains the source queue.
  - /status    : current queue, cutover progress, queue depths, order counts.
  - /reconcile : current queue, cutover duration, every order's status/trip_level.

State of record lives in PostgreSQL; the Redis queues are only the dispatch
channel. Expired leases are swept back to PENDING and re-pushed to whatever
queue is current at that moment, so orders survive the old queue being stopped.
"""

import os
import threading
import time
import uuid
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
import redis
from flask import Flask, jsonify, request
from psycopg2 import pool

DB_DSN = os.environ.get("DB_DSN", "postgresql://postgres:postgres@localhost:5432/dispatch")
REDIS_OLD_URL = os.environ.get("REDIS_OLD_URL", "redis://localhost:6390/0")
REDIS_NEW_URL = os.environ.get("REDIS_NEW_URL", "redis://localhost:6391/0")
SWEEP_INTERVAL = float(os.environ.get("SWEEP_INTERVAL_MS", "100")) / 1000.0
QUEUE_KEY = "dispatch:orders"

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    id BIGSERIAL PRIMARY KEY,
    dispatch_no TEXT NOT NULL UNIQUE,
    station_id TEXT NOT NULL,
    rec_seq BIGINT NOT NULL,
    channel TEXT NOT NULL,
    peak_mv DOUBLE PRECISION NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    trip_level INTEGER,
    lease_token TEXT,
    lease_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_station_seq UNIQUE (station_id, rec_seq)
);
CREATE SEQUENCE IF NOT EXISTS dispatch_seq;
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
"""

app = Flask(__name__)


# ---------------------------------------------------------------------------
# infrastructure
# ---------------------------------------------------------------------------

def wait_for_db():
    for _ in range(120):
        try:
            conn = psycopg2.connect(DB_DSN)
            conn.close()
            return
        except psycopg2.OperationalError:
            time.sleep(0.5)
    raise RuntimeError("database not reachable")


wait_for_db()
dbpool = pool.ThreadedConnectionPool(1, 24, dsn=DB_DSN)


def init_db():
    conn = dbpool.getconn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(SCHEMA)
    finally:
        dbpool.putconn(conn)


init_db()


def make_redis(url):
    return redis.Redis.from_url(
        url,
        decode_responses=True,
        socket_timeout=2.0,
        socket_connect_timeout=2.0,
    )


QUEUES = {"old": make_redis(REDIS_OLD_URL), "new": make_redis(REDIS_NEW_URL)}

# Active-queue pointer + cutover bookkeeping. Guarded by state_lock; the lock
# is held while flipping the pointer AND while pushing, so a report can never
# land in a queue the drainer has already finished with.
state_lock = threading.Lock()
state = {"current": "old", "cutover": None}


def push_current(dispatch_no):
    """Push to whichever queue is current right now (atomic wrt cutover flip).

    Queue discipline is LPUSH in / BRPOP out (FIFO).
    """
    with state_lock:
        name = state["current"]
        QUEUES[name].lpush(QUEUE_KEY, dispatch_no)
    return name


def order_dict(row):
    return {
        "dispatch_no": row["dispatch_no"],
        "station_id": row["station_id"],
        "rec_seq": row["rec_seq"],
        "channel": row["channel"],
        "peak_mv": row["peak_mv"],
        "status": row["status"],
        "trip_level": row["trip_level"],
    }


# ---------------------------------------------------------------------------
# /report
# ---------------------------------------------------------------------------

@app.post("/report")
def report():
    body = request.get_json(force=True, silent=True) or {}
    try:
        station = str(body["station_id"])
        seq = int(body["rec_seq"])
        channel = str(body["channel"])
        peak = float(body["peak_mv"])
    except (KeyError, TypeError, ValueError):
        return jsonify({"error": "invalid_params",
                        "required": ["station_id", "rec_seq", "channel", "peak_mv"]}), 400

    conn = dbpool.getconn()
    try:
        with conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute("SELECT nextval('dispatch_seq') AS n")
                dno = "DSP%08d" % cur.fetchone()["n"]
                cur.execute(
                    """
                    INSERT INTO orders (dispatch_no, station_id, rec_seq, channel, peak_mv)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT ON CONSTRAINT uq_station_seq DO NOTHING
                    RETURNING dispatch_no
                    """,
                    (dno, station, seq, channel, peak),
                )
                created = cur.fetchone() is not None
                if not created:
                    cur.execute(
                        "SELECT * FROM orders WHERE station_id=%s AND rec_seq=%s",
                        (station, seq),
                    )
                    existing = cur.fetchone()
    finally:
        dbpool.putconn(conn)

    if created:
        try:
            push_current(dno)
        except redis.RedisError:
            # Order is safely PENDING in the DB; the claim path falls back to a
            # DB scan when the queue comes up short, so nothing is lost.
            app.logger.warning("queue push failed for %s", dno)
        return jsonify({"dispatch_no": dno, "duplicated": False, "status": "PENDING"}), 200

    if existing["channel"] == channel and float(existing["peak_mv"]) == peak:
        return jsonify({"dispatch_no": existing["dispatch_no"],
                        "duplicated": True,
                        "status": existing["status"]}), 200
    return jsonify({"error": "conflict",
                    "message": "station_id+rec_seq already reported with different params",
                    "dispatch_no": existing["dispatch_no"]}), 409


# ---------------------------------------------------------------------------
# /claim
# ---------------------------------------------------------------------------

CLAIM_COLS = "dispatch_no, station_id, rec_seq, channel, peak_mv, lease_expires_at"


def try_claim_one(cur, dno, token, lease_s):
    cur.execute(
        """
        UPDATE orders
        SET status='CLAIMED', lease_token=%s,
            lease_expires_at = now() + make_interval(secs => %s),
            updated_at = now()
        WHERE dispatch_no=%s AND status='PENDING'
        RETURNING """ + CLAIM_COLS,
        (token, lease_s, dno),
    )
    return cur.fetchone()


def try_claim_any(cur, token, lease_s):
    cur.execute(
        """
        UPDATE orders o
        SET status='CLAIMED', lease_token=%s,
            lease_expires_at = now() + make_interval(secs => %s),
            updated_at = now()
        WHERE o.dispatch_no = (
            SELECT dispatch_no FROM orders
            WHERE status='PENDING'
            ORDER BY id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        )
        RETURNING """ + ", ".join("o." + c for c in CLAIM_COLS.split(", ")),
        (token, lease_s),
    )
    return cur.fetchone()


@app.post("/claim")
def claim():
    body = request.get_json(force=True, silent=True) or {}
    try:
        lease_ms = int(body.get("lease_ms", 1000))
        wait_ms = int(body.get("wait_ms", 3000))
    except (TypeError, ValueError):
        return jsonify({"error": "invalid_params"}), 400
    lease_ms = max(50, min(lease_ms, 60000))
    wait_ms = max(0, min(wait_ms, 10000))
    lease_s = lease_ms / 1000.0
    deadline = time.monotonic() + wait_ms / 1000.0

    while True:
        dno = None
        with state_lock:
            qname = state["current"]
        try:
            item = QUEUES[qname].brpop(QUEUE_KEY, timeout=1)
            if item:
                dno = item[1]
        except redis.RedisError:
            time.sleep(0.05)

        token = uuid.uuid4().hex
        conn = dbpool.getconn()
        try:
            with conn:
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    row = None
                    if dno is not None:
                        row = try_claim_one(cur, dno, token, lease_s)
                    if row is None and dno is None:
                        # Queue empty/unreachable: DB fallback so a backlog
                        # order is never stuck behind a lost queue message.
                        row = try_claim_any(cur, token, lease_s)
                    if row:
                        return jsonify({
                            "dispatch_no": row["dispatch_no"],
                            "station_id": row["station_id"],
                            "rec_seq": row["rec_seq"],
                            "channel": row["channel"],
                            "peak_mv": row["peak_mv"],
                            "lease_token": token,
                            "lease_ms": lease_ms,
                            "lease_expires_at": row["lease_expires_at"].isoformat(),
                        }), 200
        finally:
            dbpool.putconn(conn)

        if time.monotonic() >= deadline:
            return jsonify({"error": "no_order_available"}), 404


# ---------------------------------------------------------------------------
# /ack
# ---------------------------------------------------------------------------

@app.post("/ack")
def ack():
    body = request.get_json(force=True, silent=True) or {}
    try:
        dno = str(body["dispatch_no"])
        token = str(body["lease_token"])
        level = int(body["trip_level"])
    except (KeyError, TypeError, ValueError):
        return jsonify({"error": "invalid_params",
                        "required": ["dispatch_no", "lease_token", "trip_level"]}), 400

    conn = dbpool.getconn()
    try:
        with conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                # Single conditional UPDATE: only a live, matching, unexpired
                # credential closes the order. Anything else changes nothing.
                cur.execute(
                    """
                    UPDATE orders
                    SET status='DONE', trip_level=%s,
                        lease_token=NULL, lease_expires_at=NULL, updated_at=now()
                    WHERE dispatch_no=%s
                      AND status='CLAIMED'
                      AND lease_token=%s
                      AND lease_expires_at > now()
                    """,
                    (level, dno, token),
                )
                if cur.rowcount == 1:
                    return jsonify({"ok": True, "dispatch_no": dno,
                                    "trip_level": level, "status": "DONE"}), 200
                cur.execute("SELECT status, trip_level FROM orders WHERE dispatch_no=%s", (dno,))
                row = cur.fetchone()
                if not row:
                    return jsonify({"error": "unknown_dispatch_no"}), 404
                return jsonify({"error": "stale_or_expired_token",
                                "dispatch_no": dno,
                                "status": row["status"],
                                "trip_level": row["trip_level"]}), 409
    finally:
        dbpool.putconn(conn)


# ---------------------------------------------------------------------------
# /cutover
# ---------------------------------------------------------------------------

@app.post("/cutover")
def cutover():
    body = request.get_json(force=True, silent=True) or {}
    target = body.get("target", "new")
    if target not in QUEUES:
        return jsonify({"error": "unknown_queue", "queues": sorted(QUEUES)}), 400

    with state_lock:
        source = state["current"]
        cov = state["cutover"]
        if cov and cov["state"] == "in_progress":
            return jsonify({"error": "cutover_in_progress"}), 409
        if source == target:
            return jsonify({"message": "already_on_target",
                            "current_queue": source, "cutover": cov}), 200
        try:
            QUEUES[target].ping()
        except redis.RedisError:
            return jsonify({"error": "target_queue_unreachable", "target": target}), 502
        started = datetime.now(timezone.utc)
        # Flip first: every push from here on goes to the target queue, so once
        # the source drains empty it stays empty.
        state["current"] = target
        state["cutover"] = {
            "state": "in_progress",
            "from": source,
            "to": target,
            "started_at": started.isoformat(),
            "completed_at": None,
            "duration_ms": None,
            "drained": 0,
        }

    src, dst = QUEUES[source], QUEUES[target]
    drained = 0
    empty_hits = 0
    failed = False
    while True:
        try:
            item = src.rpop(QUEUE_KEY)  # oldest first
        except redis.RedisError:
            # Source unreachable mid-drain: anything left there is still
            # PENDING in the DB and reachable via the claim fallback.
            break
        if item is None:
            empty_hits += 1
            if empty_hits >= 3:
                break
            time.sleep(0.05)
            continue
        empty_hits = 0
        try:
            dst.lpush(QUEUE_KEY, item)  # keeps FIFO order in the target
            drained += 1
        except redis.RedisError:
            try:
                src.rpush(QUEUE_KEY, item)  # put it back where it was
            except redis.RedisError:
                pass
            failed = True
            break

    if failed:
        with state_lock:
            state["current"] = source
            state["cutover"] = {"state": "failed", "from": source, "to": target,
                                "started_at": started.isoformat(),
                                "completed_at": datetime.now(timezone.utc).isoformat(),
                                "duration_ms": None, "drained": drained}
        return jsonify({"error": "cutover_failed", "current_queue": source}), 502

    completed = datetime.now(timezone.utc)
    duration_ms = (completed - started).total_seconds() * 1000.0
    with state_lock:
        state["cutover"].update({"state": "completed",
                                 "completed_at": completed.isoformat(),
                                 "duration_ms": duration_ms,
                                 "drained": drained})
        snapshot = dict(state["cutover"])
    return jsonify({"message": "cutover_completed",
                    "current_queue": target, "cutover": snapshot}), 200


# ---------------------------------------------------------------------------
# /status, /reconcile, /health
# ---------------------------------------------------------------------------

@app.get("/status")
def status():
    with state_lock:
        snapshot = {"current_queue": state["current"],
                    "cutover": dict(state["cutover"]) if state["cutover"] else None}
    depths = {}
    for name, q in QUEUES.items():
        try:
            depths[name] = q.llen(QUEUE_KEY)
        except redis.RedisError:
            depths[name] = None  # queue unreachable (e.g. old MQ stopped)
    counts = {}
    conn = dbpool.getconn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT status, count(*) FROM orders GROUP BY status")
                for st, c in cur.fetchall():
                    counts[st] = c
    finally:
        dbpool.putconn(conn)
    return jsonify({**snapshot, "queue_depths": depths, "order_counts": counts})


@app.get("/reconcile")
def reconcile():
    conn = dbpool.getconn()
    try:
        with conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT dispatch_no, station_id, rec_seq, channel, peak_mv,
                           status, trip_level
                    FROM orders ORDER BY id
                    """
                )
                orders = [order_dict(r) for r in cur.fetchall()]
    finally:
        dbpool.putconn(conn)
    with state_lock:
        current = state["current"]
        cov = dict(state["cutover"]) if state["cutover"] else None
    return jsonify({
        "current_queue": current,
        "cutover": cov,
        "cutover_duration_ms": cov["duration_ms"] if cov else None,
        "orders": orders,
    })


@app.get("/health")
def health():
    with state_lock:
        current = state["current"]
    return jsonify({"ok": True, "current_queue": current})


# ---------------------------------------------------------------------------
# lease sweeper: expired leases -> PENDING -> re-pushed to the *current* queue
# ---------------------------------------------------------------------------

def sweeper():
    while True:
        try:
            conn = dbpool.getconn()
            try:
                with conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            UPDATE orders
                            SET status='PENDING', lease_token=NULL,
                                lease_expires_at=NULL, updated_at=now()
                            WHERE status='CLAIMED'
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at <= now()
                            RETURNING dispatch_no
                            """
                        )
                        expired = [r[0] for r in cur.fetchall()]
            finally:
                dbpool.putconn(conn)
            for dno in expired:
                try:
                    push_current(dno)
                except redis.RedisError:
                    pass  # still PENDING in DB; claim fallback will find it
        except Exception as exc:  # keep the sweeper alive no matter what
            app.logger.warning("sweeper error: %s", exc)
        time.sleep(SWEEP_INTERVAL)


threading.Thread(target=sweeper, daemon=True, name="lease-sweeper").start()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000, threaded=True)
