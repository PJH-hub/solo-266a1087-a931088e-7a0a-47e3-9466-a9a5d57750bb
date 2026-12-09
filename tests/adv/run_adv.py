"""Adversarial regression checks for the dispatch service (no Docker).

Reuses the fake infrastructure from tests/sim and drives the real dispatch
API over real HTTP to verify behaviour that the happy-path stress run does not
exercise:

  1. A "hung" current queue (every call blocks past the socket timeout)
     must not drag /health, /status or POST /cutover past 2 seconds;
     /status must report the unreachable queue depth as null.
  2. A DB-only backlog (report push failed) is claimable, including with
     wait_ms=0, while fresh reports keep landing in the queue, and the claim
     never sits an extra second on the queue.
  3. A stale non-PENDING queue head does not turn a wait_ms=0 claim into a
     404 when a PENDING order exists (DB fallback).
  4. Orders moved to the target queue before a cutover rollback are still
     claimed and closed while new reports keep arriving; after a successful
     cutover no concurrent report lands in the old queue.
  5. A target-queue failure mid-drain returns 502 and reverts the pointer.

Usage: python3 tests/adv/run_adv.py   (exit 0 = all checks pass)
"""

import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
SIM = os.path.join(ROOT, "tests", "sim")
sys.path.insert(0, SIM)

import fake_flask  # noqa: E402
import fake_pg  # noqa: E402
import fake_redis  # noqa: E402
import run_sim  # noqa: E402

BASE = f"http://127.0.0.1:{os.environ.get('ADV_PORT', '18001')}"
failures = []


def check(cond, msg):
    if cond:
        print(f"  PASS  {msg}", flush=True)
    else:
        print(f"  FAIL  {msg}", flush=True)
        failures.append(msg)


def api(method, path, body=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode()
            return resp.status, (json.loads(raw) if raw else {}), time.monotonic() - t0
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        try:
            payload = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            payload = {"raw": raw}
        return e.code, payload, time.monotonic() - t0
    except Exception as e:
        return -1, {"error": f"transport: {e}"}, time.monotonic() - t0


def drain_pending():
    """Lease-and-close every PENDING order so the next check starts clean."""
    while True:
        st, r, _ = api("POST", "/claim", {"lease_ms": 60000, "wait_ms": 0})
        if st != 200:
            return
        api("POST", "/ack", {"dispatch_no": r["dispatch_no"],
                             "lease_token": r["lease_token"], "trip_level": 0})


def main():
    port = int(os.environ.get("ADV_PORT", "18001"))
    server = ThreadingHTTPServer(("127.0.0.1", port), run_sim.Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"[adv] dispatch listening on {BASE}", flush=True)
    time.sleep(0.2)

    old = fake_redis._registry[os.environ["REDIS_OLD_URL"]]
    new = fake_redis._registry[os.environ["REDIS_NEW_URL"]]

    # --- reproduce "current queue container hung, concurrent writes going" ---
    print("[1] hung current queue: endpoints must answer within 2s", flush=True)
    fake_redis.hang(os.environ["REDIS_OLD_URL"])  # blocks until socket timeout

    stop_rep = threading.Event()
    rep_err = []

    def report_loop(tag):
        i = 0
        while not stop_rep.is_set():
            i += 1
            st, r, _ = api("POST", "/report",
                           {"station_id": tag, "rec_seq": i,
                            "channel": "CH-0", "peak_mv": 10.0 + i})
            if st != 200:
                rep_err.append((tag, st, r))
            time.sleep(0.01)

    reporters = [threading.Thread(target=report_loop, args=(f"H{i}",), daemon=True)
                 for i in range(3)]
    for t in reporters:
        t.start()
    time.sleep(0.3)

    st, r, dt = api("GET", "/health")
    check(st == 200 and dt < 2.0, f"/health with hung queue returned {st} in {dt:.2f}s")
    st, r, dt = api("GET", "/status")
    check(st == 200 and dt < 2.0, f"/status with hung queue returned {st} in {dt:.2f}s")
    check(r.get("queue_depths", {}).get("old") is None,
          f"/status reports hung old depth as null (got {r.get('queue_depths')})")
    stop_rep.set()
    for t in reporters:
        t.join(timeout=2)
    check(not rep_err, f"reports kept succeeding while queue hung ({rep_err[:2]})")

    # Drain any DB-only orders so later checks start clean (ack them, else the
    # short leases expire and the sweeper feeds them straight back as PENDING).
    while True:
        st, r, _ = api("POST", "/claim", {"lease_ms": 60000, "wait_ms": 0})
        if st != 200:
            break
        api("POST", "/ack", {"dispatch_no": r["dispatch_no"],
                             "lease_token": r["lease_token"], "trip_level": 0})

    # --- cutover to a healthy target while the source hangs -----------------
    print("[2] /cutover to healthy queue while source hangs", flush=True)
    st, r, dt = api("POST", "/cutover", {"target": "new"}, timeout=5)
    check(st == 200 and r.get("current_queue") == "new",
          f"cutover returned {st} current={r.get('current_queue')} in {dt:.2f}s")
    check(dt < 2.0, f"cutover returned in {dt:.2f}s (< 2s)")
    check(r.get("cutover", {}).get("state") == "completed",
          f"cutover completed (state={r.get('cutover', {}).get('state')})")

    # --- DB-only backlog claiming -----------------------------------------
    # Move active queue back to a healthy "old" for a clean claim test.
    print("[3] DB-only backlog + fresh queue traffic is claimable", flush=True)
    fake_redis.hang(os.environ["REDIS_OLD_URL"], False)
    time.sleep(0.6)  # let the queue breaker close again before probing it
    # Cut back: old is healthy now, new healthy; dispatch currently on new.
    st, r, _ = api("POST", "/cutover", {"target": "old"}, timeout=5)
    check(st == 200 and r.get("current_queue") == "old", "cutover back to old")

    # Inject a DB-only order: for a moment the queue is down, so /report stores
    # it in the DB but its push fails.
    old._cond.acquire()
    old._down = True
    old._cond.release()
    st, r, _ = api("POST", "/report",
                   {"station_id": "DBONLY", "rec_seq": 1, "channel": "CH", "peak_mv": 1.0})
    check(st == 200, "DB-only order accepted into the DB")
    dno_dbonly = r.get("dispatch_no")
    old._cond.acquire()
    old._down = False
    old._cond.release()
    time.sleep(0.6)  # let the queue breaker close again

    # Meanwhile keep fresh reports landing in the live queue, so the queue is
    # never empty and the DB-only order cannot just "wait for an empty queue".
    flood_stop = threading.Event()

    def flood():
        i = 0
        while not flood_stop.is_set():
            i += 1
            time.sleep(0.02)
            api("POST", "/report",
                {"station_id": "FLOOD", "rec_seq": i,
                 "channel": "CH", "peak_mv": 2.0})  # left PENDING on purpose

    th = threading.Thread(target=flood, daemon=True)
    th.start()
    time.sleep(0.2)
    st, r, dt = api("POST", "/claim", {"lease_ms": 500, "wait_ms": 0})
    check(st == 200 and r.get("dispatch_no") == dno_dbonly,
          f"wait_ms=0 claim took DB-only order (got {r.get('dispatch_no')} st={st}) "
          f"in {dt:.3f}s")
    check(dt < 0.5, f"wait_ms=0 claim did not block (returned in {dt:.3f}s)")
    # close it so it does not linger (stale token is irrelevant here)
    api("POST", "/ack", {"dispatch_no": dno_dbonly,
                          "lease_token": r.get("lease_token"), "trip_level": 1})
    flood_stop.set()
    th.join(timeout=2)
    drain_pending()

    # --- stale queue head must not cause 404 with pending DB rows ----------
    print("[4] stale non-PENDING queue head with wait_ms=0", flush=True)
    # Report one order and immediately ack-close it; then a duplicate stale
    # message is planted at the queue head (as a duplicate/old push would be).
    st, r, _ = api("POST", "/report",
                   {"station_id": "STALE", "rec_seq": 1, "channel": "C", "peak_mv": 3.0})
    dno_stale = r["dispatch_no"]
    # Force the stale test order to the head regardless of other backlog by
    # claiming it from the DB and then closing it.
    old._cond.acquire()
    old._data[:] = []
    old._cond.release()
    st, c, _ = api("POST", "/claim", {"lease_ms": 60000, "wait_ms": 1})
    check(st == 200 and c.get("dispatch_no") == dno_stale,
          f"claim stale-test order (got {c.get('dispatch_no')} st={st})")
    api("POST", "/ack", {"dispatch_no": dno_stale,
                          "lease_token": c["lease_token"], "trip_level": 2})
    fake_redis._registry[os.environ["REDIS_OLD_URL"]].lpush("dispatch:orders", dno_stale)
    # Add a genuinely PENDING order somewhere so the DB has something to give.
    st, r, _ = api("POST", "/report",
                   {"station_id": "READY", "rec_seq": 1, "channel": "C", "peak_mv": 4.0})
    dno_ready = r["dispatch_no"]
    # Make its queue message missing (as with a failed push): delete all queue
    # contents except the stale head - simplest: clear then re-add stale head.
    old._cond.acquire()
    old._data[:] = [dno_stale]
    old._cond.release()
    st, c, dt = api("POST", "/claim", {"lease_ms": 500, "wait_ms": 0})
    check(st == 200 and c.get("dispatch_no") == dno_ready,
          f"stale head with wait_ms=0 claimed pending order (got {c.get('dispatch_no')} "
          f"st={st}) in {dt:.3f}s")
    check(dt < 0.5, f"stale-head claim returned promptly ({dt:.3f}s)")

    # --- rollback: orders moved to target remain claimable -----------------
    print("[5] failed cutover rollback leaves target-moved orders claimable", flush=True)
    # Put a batch of PENDING orders in the old queue, then a cutover where the
    # target fails after it has drained some of them.
    pending = []
    for i in range(5):
        st, r, _ = api("POST", "/report",
                       {"station_id": "MOVED", "rec_seq": i,
                        "channel": "C", "peak_mv": 5.0})
        pending.append(r["dispatch_no"])
    # Ensure old holds them.
    old._cond.acquire()
    old._data[:] = list(reversed(pending))  # LPUSH order preserved
    old._cond.release()

    # Arm the target to fail on its second LPUSH (first absorbs one item).
    calls = {"n": 0}
    orig_lpush = new.lpush

    def flaky_lpush(key, value):
        calls["n"] += 1
        if calls["n"] >= 2:
            raise fake_redis.RedisError("simulated target failure mid-drain")
        return orig_lpush(key, value)

    new.lpush = flaky_lpush
    st, r, dt = api("POST", "/cutover", {"target": "new"}, timeout=5)
    new.lpush = orig_lpush
    check(st == 502, f"mid-drain target failure returned {st} (want 502)")
    check(r.get("current_queue") == "old", f"pointer reverted to old ({r.get('current_queue')})")
    check(dt < 2.0, f"failed cutover returned in {dt:.2f}s")
    # A concurrent report after the rollback must land in old, not new.
    st, r, _ = api("POST", "/report",
                   {"station_id": "AFTERROLL", "rec_seq": 1, "channel": "C", "peak_mv": 6.0})
    after = r["dispatch_no"]
    old._cond.acquire()
    in_old = after in old._data
    old._cond.release()
    check(in_old, "post-rollback report lands in old queue")

    # New reports keep arriving; the moved + reverted backlog must all be claimable.
    stop2 = threading.Event()

    def flood2():
        i = 0
        while not stop2.is_set():
            i += 1
            time.sleep(0.02)
            api("POST", "/report",
                {"station_id": "FLOOD2", "rec_seq": i, "channel": "C", "peak_mv": 7.0})

    t2 = threading.Thread(target=flood2, daemon=True)
    t2.start()
    claimed = set()
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and not set(pending) <= claimed:
        st, c, _ = api("POST", "/claim", {"lease_ms": 100, "wait_ms": 0})
        if st == 200:
            claimed.add(c["dispatch_no"])
            api("POST", "/ack", {"dispatch_no": c["dispatch_no"],
                                  "lease_token": c["lease_token"], "trip_level": 3})
    stop2.set()
    t2.join(timeout=2)
    check(set(pending) <= claimed,
          f"orders moved before rollback all claimed ({sorted(set(pending) - claimed)})")

    # --- successful cutover: no concurrent report lands in old -------------
    print("[6] after cutover no concurrent report lands in the old queue", flush=True)
    st, r, _ = api("POST", "/cutover", {"target": "new"}, timeout=5)
    check(st == 200, f"cutover succeeded ({st})")
    old._cond.acquire()
    old._data[:] = []
    old._cond.release()
    stop3 = threading.Event()

    def flood3():
        i = 0
        while not stop3.is_set():
            i += 1
            time.sleep(0.005)
            api("POST", "/report",
                {"station_id": "FLOOD3", "rec_seq": i, "channel": "C", "peak_mv": 8.0})

    t3 = threading.Thread(target=flood3, daemon=True)
    t3.start()
    time.sleep(0.5)
    stop3.set()
    t3.join(timeout=2)
    old._cond.acquire()
    leftover_old = len(old._data)
    old._cond.release()
    check(leftover_old == 0, f"old queue empty after cutover ({leftover_old} items left)")

    server.shutdown()
    if failures:
        print(f"RESULT: FAIL ({len(failures)} check(s))", flush=True)
        return 1
    print("RESULT: PASS", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
