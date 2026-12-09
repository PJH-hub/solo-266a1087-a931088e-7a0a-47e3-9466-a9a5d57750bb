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

Design notes (important for operating with an unresponsive queue):

State of record lives in PostgreSQL; the Redis queues are only a dispatch
hint channel. Because the DB is authoritative, /claim selects the oldest
PENDING row directly (FOR UPDATE SKIP LOCKED) instead of trusting a queue
message. That makes claims independent of queue health and makes orders that
never made it into a queue (push failed) or that were moved to the target
queue before a cutover rollback immediately claimable, even while new orders
keep arriving.

Every Redis operation uses a short socket timeout and no application lock is
ever held across network I/O, so an unresponsive ("stuck") queue container
cannot drag /health, /status or /cutover. Queue depth of an unreachable queue
is reported as null.

/cutover flips the pointer under the state condition, then waits briefly for
pushes that started before the flip to settle before draining; consequently
no post-cutover push can land in the old queue once the cutover reports
completed. It drains with a strict time budget and reverts the pointer with a
502 if the target queue fails mid-drain.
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

# Every queue call must fail fast: a stuck container must never be able to
# hold a request for anywhere near the 2s responsiveness budget.
QUEUE_SOCKET_TIMEOUT = float(os.environ.get("QUEUE_SOCKET_TIMEOUT_S", "0.4"))
# Max time to let pushes that started before the cutover flip finish before
# the source queue is drained. Bounded so /cutover stays under 2 seconds.
CUTOVER_SETTLE_S = float(os.environ.get("CUTOVER_SETTLE_S", "0.5"))
# Claim polling granularity while no PENDING order exists.
CLAIM_POLL_S = 0.05
# Max time a single /claim blocks on a queue pop (wait_ms=0 uses an
# immediate RPOP). Bounded so the queue hint can never overrun the wait budget.
CLAIM_QUEUE_WAIT_S = 0.35
# After a queue operation fails, stop probing that queue for this long. Avoids
# paying the socket timeout once per request when a container is hung.
QUEUE_RETRY_S = float(os.environ.get("QUEUE_RETRY_S", "0.5"))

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
        socket_timeout=QUEUE_SOCKET_TIMEOUT,
        socket_connect_timeout=QUEUE_SOCKET_TIMEOUT,
    )


QUEUES = {"old": make_redis(REDIS_OLD_URL), "new": make_redis(REDIS_NEW_URL)}

# Per-queue circuit breaker: after a failed operation, skip that queue for
# QUEUE_RETRY_S instead of paying the socket timeout on every request.
_queue_fault_lock = threading.Lock()
_queue_fault = {"old": 0.0, "new": 0.0}


def queue_usable(name):
    with _queue_fault_lock:
        return time.monotonic() >= _queue_fault[name]


def queue_note_ok(name):
    with _queue_fault_lock:
        _queue_fault[name] = 0.0


def queue_note_fault(name):
    with _queue_fault_lock:
        _queue_fault[name] = time.monotonic() + QUEUE_RETRY_S


def queue_call(name, fn, *args, **kwargs):
    """Run a short queue operation, tripping the breaker on transport errors."""
    try:
        out = fn(*args, **kwargs)
    except redis.RedisError:
        queue_note_fault(name)
        raise
    queue_note_ok(name)
    return out


# Active-queue pointer + cutover bookkeeping. `state_lock` is a Condition so
# pushes can announce completion and /cutover can wait for pre-flip pushes to
# settle. It is held only for in-memory bookkeeping -- never across queue I/O,
# so a stuck queue cannot block /health or /status behind it.
state_lock = threading.Condition()
state = {
    "current": "old",
    "cutover": None,
    "inflight": {"old": 0, "new": 0},
}


def push_current(dispatch_no):
    """Push to whichever queue is current right now.

    The queue name is resolved under the lock and the push happens *outside*
    it, while an in-flight counter lets /cutover know when every push that
    chose the source queue has finished (and therefore can no longer append to
    a queue that has already been drained).

    Queue discipline is LPUSH in / RPOP out (FIFO).
    """
    with state_lock:
        name = state["current"]
        state["inflight"][name] += 1
    try:
        queue_call(name, QUEUES[name].lpush, QUEUE_KEY, dispatch_no)
    finally:
        with state_lock:
            state["inflight"][name] -= 1
            state_lock.notify_all()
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
            # Order is safely PENDING in the DB; /claim selects PENDING rows
            # from the DB directly, so a lost queue message cannot strand it.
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
    """Lease the oldest PENDING order, whichever queue (if any) it sits in.

    Postgres SKIP LOCKED keeps exclusive leases without blocking concurrent
    claimers. This is the DB fallback that runs *whenever* the queue hint
    fails to yield a claimable order -- not only when the queue was empty --
    so DB-only orders (push failed) and orders moved to the target queue
    before a cutover rollback stay claimable while fresh orders keep arriving.
    """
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
        # Queue hint pop. Only block on the queue when there is budget left
        # AND the queue is healthy; a tripped breaker goes straight to the DB
        # fallback so a hung container costs zero wait and no per-request
        # socket timeout.
        dno = None
        with state_lock:
            qname = state["current"]
        if queue_usable(qname):
            try:
                if wait_ms > 0:
                    item = queue_call(qname, QUEUES[qname].brpop, QUEUE_KEY,
                                      timeout=CLAIM_QUEUE_WAIT_S)
                else:
                    item = queue_call(qname, QUEUES[qname].rpop, QUEUE_KEY)
                if item:
                    dno = item[1]
            except redis.RedisError:
                pass

        token = uuid.uuid4().hex
        conn = dbpool.getconn()
        try:
            with conn:
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    row = None
                    if dno is not None:
                        row = try_claim_one(cur, dno, token, lease_s)
                    if row is None:
                        # Queue hint failed to yield a claimable order (empty,
                        # unreachable, or a stale/non-PENDING head). The DB is
                        # the source of truth, so fall back to it unconditionally:
                        # otherwise a backlog order with no usable queue message
                        # would starve behind a stream of fresh reports.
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

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return jsonify({"error": "no_order_available"}), 404
        # Do not burn a whole second when wait_ms=0 or when less remains than
        # the next queue poll: the DB fallback above already ran.
        if remaining < CLAIM_POLL_S:
            time.sleep(remaining)
        else:
            time.sleep(CLAIM_POLL_S)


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

def _ping_target(name):
    try:
        queue_call(name, QUEUES[name].ping)
        return True
    except redis.RedisError:
        return False


@app.post("/cutover")
def cutover():
    body = request.get_json(force=True, silent=True) or {}
    target = body.get("target", "new")
    if target not in QUEUES:
        return jsonify({"error": "unknown_queue", "queues": sorted(QUEUES)}), 400

    # Pre-check without doing any I/O under the lock.
    with state_lock:
        cov = state["cutover"]
        if cov and cov["state"] == "in_progress":
            return jsonify({"error": "cutover_in_progress"}), 409
        source = state["current"]
        if source == target:
            return jsonify({"message": "already_on_target",
                            "current_queue": source, "cutover": cov}), 200

    # Reachability check happens outside the lock and under the short socket
    # timeout, so a stuck queue can neither block nor poison the lock.
    if not _ping_target(target):
        return jsonify({"error": "target_queue_unreachable", "target": target}), 502

    started = datetime.now(timezone.utc)
    with state_lock:
        # Re-check: another cutover may have completed while we pinged.
        if state["cutover"] and state["cutover"]["state"] == "in_progress":
            return jsonify({"error": "cutover_in_progress"}), 409
        source = state["current"]
        if source == target:
            return jsonify({"message": "already_on_target",
                            "current_queue": source,
                            "cutover": state["cutover"]}), 200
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
        settle_deadline = time.monotonic() + CUTOVER_SETTLE_S
        # Let pushes that resolved the source queue before the flip finish.
        # Without this, such a push could append to `source` after the drain
        # below had already decided it was empty.
        while state["inflight"][source] > 0:
            remaining = settle_deadline - time.monotonic()
            if remaining <= 0:
                break
            state_lock.wait(remaining)

    src, dst = QUEUES[source], QUEUES[target]
    drained = 0
    empty_hits = 0
    failed = False
    while True:
        try:
            item = queue_call(source, src.rpop, QUEUE_KEY)  # oldest first
        except redis.RedisError:
            # Source unreachable mid-drain: anything left there is still
            # PENDING in the DB and reachable via /claim's DB selection.
            break
        if item is None:
            empty_hits += 1
            if empty_hits >= 2:
                break
            time.sleep(0.02)
            continue
        empty_hits = 0
        try:
            queue_call(target, dst.lpush, QUEUE_KEY, item)  # keeps FIFO in target
            drained += 1
        except redis.RedisError:
            try:
                src.rpush(QUEUE_KEY, item)  # put it back where it was
            except redis.RedisError:
                pass
            failed = True
            break

    completed = datetime.now(timezone.utc)
    if failed:
        # Target failed mid-drain: revert the active pointer so new reports
        # keep going to the source queue. Already-drained items are still
        # PENDING in the DB and claimable via the DB path.
        with state_lock:
            state["current"] = source
            state["cutover"] = {"state": "failed", "from": source, "to": target,
                                "started_at": started.isoformat(),
                                "completed_at": completed.isoformat(),
                                "duration_ms": None, "drained": drained}
        return jsonify({"error": "cutover_failed", "current_queue": source}), 502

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
        if not queue_usable(name):
            depths[name] = None  # breaker open: don't pay the timeout again
            continue
        try:
            depths[name] = queue_call(name, q.llen, QUEUE_KEY)
        except redis.RedisError:
            depths[name] = None  # queue unreachable (e.g. old MQ stopped/stuck)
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
                    pass  # still PENDING in DB; /claim's DB path will find it
        except Exception as exc:  # keep the sweeper alive no matter what
            app.logger.warning("sweeper error: %s", exc)
        time.sleep(SWEEP_INTERVAL)


threading.Thread(target=sweeper, daemon=True, name="lease-sweeper").start()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000, threaded=True)
