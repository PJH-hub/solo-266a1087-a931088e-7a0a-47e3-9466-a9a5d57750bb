"""
Concurrent stress / acceptance client (并发压测端).

Scenario:
  1. Reporter thread continuously reports fault records (unique station+seq),
     interleaving exact re-sends (must return the original dispatch_no) and
     conflicting re-sends (must be rejected with 409).
  2. Worker threads claim orders with random leases, ack most of them with a
     trip level inside the lease, and deliberately let some leases expire so
     the orders get re-dispatched.
  3. Mid-run the main thread cuts the dispatch queue over old -> new, waits
     for the cutover to complete, then stops the old MQ container while two
     freshly claimed orders are still in flight (their leases expire only
     after the old queue is gone).
  4. Everything must still complete. Stale credentials must be rejected.
  5. Finally the client reconciles: /reconcile must show queue=new, a cutover
     duration, and every order DONE with the trip level this client confirmed.

Exit code 0 = PASS, 1 = FAIL.
"""

import json
import os
import random
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = os.environ.get("DISPATCH_URL", "http://localhost:8000")
NUM_ORDERS = int(os.environ.get("NUM_ORDERS", "120"))
WORKERS = int(os.environ.get("WORKERS", "8"))
OLD_MQ_CONTAINER = os.environ.get("OLD_MQ_CONTAINER", "gsb-mq-old")
STOP_OLD_MQ = os.environ.get("STOP_OLD_MQ", "1") == "1"
CUTOVER_AT = float(os.environ.get("CUTOVER_AT", "0.4"))
GLOBAL_DEADLINE_S = float(os.environ.get("GLOBAL_DEADLINE_S", "240"))
SEED = int(os.environ.get("SEED", str(int(time.time()))))

random.seed(SEED)
RUN_BASE = random.randint(1, 900) * 100000  # unique rec_seq space per run

lock = threading.Lock()
errors = []
reported = {}       # (station, seq) -> {dispatch_no, channel, peak_mv}
dispatch_nos = {}   # dispatch_no -> (station, seq)   [collision detection]
acks = {}           # dispatch_no -> trip_level confirmed by the server
stale_tokens = {}   # dispatch_no -> [expired lease tokens]
expire_counts = {}  # dispatch_no -> times deliberately expired
counters = {"report": 0, "dup": 0, "conflict": 0, "claim": 0, "claim_empty": 0,
            "ack": 0, "lease_expired": 0, "stale_rejected": 0}
inflight_at_stop = []  # claims held across the old-queue shutdown
reporter_done = threading.Event()


def note_error(msg):
    with lock:
        errors.append(msg)
    print(f"[ERROR] {msg}", flush=True)


def bump(key, n=1):
    with lock:
        counters[key] = counters.get(key, 0) + n


def api(method, path, body=None, timeout=20):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        try:
            payload = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            payload = {"raw": raw}
        return e.code, payload
    except Exception as e:
        return -1, {"error": f"transport: {e}"}


# --------------------------------------------------------------------------
# reporter
# --------------------------------------------------------------------------

def report_loop():
    rnd = random.Random(SEED + 1)
    try:
        for i in range(NUM_ORDERS):
            station = f"ST-{i % 6:02d}"
            seq = RUN_BASE + i
            channel = f"CH-{i % 8}"
            peak = round(rnd.uniform(50.0, 12000.0), 2)
            body = {"station_id": station, "rec_seq": seq,
                    "channel": channel, "peak_mv": peak}
            st, r = api("POST", "/report", body)
            if st == 200 and not r.get("duplicated") and r.get("dispatch_no"):
                dno = r["dispatch_no"]
                with lock:
                    reported[(station, seq)] = {"dispatch_no": dno,
                                                "channel": channel, "peak_mv": peak}
                    if dno in dispatch_nos:
                        errors.append(f"dispatch_no collision: {dno}")
                    dispatch_nos[dno] = (station, seq)
                bump("report")
            else:
                note_error(f"report failed: st={st} resp={r} body={body}")
                continue
            # exact re-send -> original dispatch_no
            if rnd.random() < 0.25:
                st2, r2 = api("POST", "/report", body)
                if st2 == 200 and r2.get("duplicated") and r2.get("dispatch_no") == dno:
                    bump("dup")
                else:
                    note_error(f"duplicate resend mismatch: st={st2} resp={r2} want dno={dno}")
            # same station+seq, different params -> 409
            if rnd.random() < 0.15:
                bad = dict(body)
                bad["peak_mv"] = peak + 333.0
                st3, r3 = api("POST", "/report", bad)
                if st3 == 409:
                    bump("conflict")
                else:
                    note_error(f"conflict not rejected: st={st3} resp={r3}")
            time.sleep(rnd.uniform(0.005, 0.03))
    finally:
        reporter_done.set()
    print(f"[reporter] finished: {counters.get('report')} orders reported", flush=True)


# --------------------------------------------------------------------------
# workers
# --------------------------------------------------------------------------

def all_done():
    with lock:
        return reporter_done.is_set() and len(acks) >= NUM_ORDERS


def worker_loop(wid):
    rnd = random.Random(SEED + 100 + wid)
    while not all_done():
        lease_ms = rnd.choice([300, 500, 800, 1200])
        st, c = api("POST", "/claim", {"lease_ms": lease_ms, "wait_ms": 2000})
        if st == 404:
            bump("claim_empty")
            continue
        if st != 200:
            note_error(f"claim failed: st={st} resp={c}")
            time.sleep(0.2)
            continue
        bump("claim")
        dno, token = c["dispatch_no"], c["lease_token"]
        with lock:
            ec = expire_counts.get(dno, 0)
        if rnd.random() < 0.25 and ec < 2:
            # let the lease expire on purpose; the order must be re-dispatched
            with lock:
                expire_counts[dno] = ec + 1
                stale_tokens.setdefault(dno, []).append(token)
            bump("lease_expired")
            time.sleep(lease_ms / 1000.0 + 0.4)
            continue
        # ack well inside the lease: a legal ack must never fail
        time.sleep(rnd.uniform(0.02, max(0.03, lease_ms / 1000.0 * 0.4)))
        level = rnd.randint(1, 5)
        st2, r2 = api("POST", "/ack",
                      {"dispatch_no": dno, "lease_token": token, "trip_level": level})
        if st2 == 200:
            with lock:
                acks[dno] = level
            bump("ack")
        else:
            note_error(f"legal ack rejected: dno={dno} st={st2} resp={r2}")


# --------------------------------------------------------------------------
# main scenario
# --------------------------------------------------------------------------

def wait_health():
    deadline = time.time() + 120
    while time.time() < deadline:
        st, _ = api("GET", "/health", timeout=5)
        if st == 200:
            return True
        time.sleep(1)
    return False


def verify_reconcile(rec):
    ok = True

    def chk(cond, msg):
        nonlocal ok
        if not cond:
            note_error(msg)
            ok = False

    chk(rec.get("current_queue") == "new",
        f"reconcile current_queue={rec.get('current_queue')} != 'new'")
    cov = rec.get("cutover") or {}
    chk(cov.get("state") == "completed", f"cutover state={cov.get('state')} != completed")
    dur = rec.get("cutover_duration_ms")
    chk(dur is not None and dur >= 0, f"cutover_duration_ms invalid: {dur}")
    orders = rec.get("orders") or []
    chk(len(orders) == NUM_ORDERS,
        f"reconcile order count={len(orders)} != {NUM_ORDERS}")

    with lock:
        rep = dict(reported)
        ack_map = dict(acks)
    seen = set()
    for o in orders:
        dno = o.get("dispatch_no")
        if dno in seen:
            note_error(f"duplicate dispatch_no in reconcile: {dno}")
            ok = False
        seen.add(dno)
        key = (o.get("station_id"), o.get("rec_seq"))
        exp = rep.get(key)
        if not exp:
            note_error(f"unknown order in reconcile: {key}")
            ok = False
            continue
        chk(exp["dispatch_no"] == dno,
            f"dispatch_no mismatch for {key}: {dno} != {exp['dispatch_no']}")
        chk(o.get("status") == "DONE", f"order {dno} status={o.get('status')} != DONE")
        chk(o.get("channel") == exp["channel"]
            and abs(float(o.get("peak_mv", -1)) - exp["peak_mv"]) < 1e-9,
            f"param drift for {dno}")
        chk(ack_map.get(dno) == o.get("trip_level"),
            f"trip_level mismatch for {dno}: reconcile={o.get('trip_level')} "
            f"client_confirmed={ack_map.get(dno)}")
    for key, meta in rep.items():
        chk(meta["dispatch_no"] in seen,
            f"order missing from reconcile: {key} {meta['dispatch_no']}")
    # the orders held in flight across the old-queue shutdown must be DONE
    for c in inflight_at_stop:
        dno = c["dispatch_no"]
        chk(ack_map.get(dno) is not None,
            f"in-flight-at-stop order {dno} was not re-dispatched and completed")
    print(f"[reconcile] current_queue={rec.get('current_queue')} "
          f"cutover_duration_ms={dur} orders={len(orders)}", flush=True)
    return ok


def main():
    print(f"[stress] target={BASE} orders={NUM_ORDERS} workers={WORKERS} "
          f"seed={SEED} run_base={RUN_BASE}", flush=True)
    if not wait_health():
        print("[FATAL] dispatch service not healthy", flush=True)
        return 1

    reporter = threading.Thread(target=report_loop, daemon=True)
    reporter.start()
    workers = [threading.Thread(target=worker_loop, args=(i,), daemon=True)
               for i in range(WORKERS)]
    for w in workers:
        w.start()

    # --- trigger cutover once enough orders are in flight -----------------
    deadline = time.time() + 120
    while True:
        with lock:
            n = len(reported)
        if n >= int(NUM_ORDERS * CUTOVER_AT):
            break
        if time.time() > deadline:
            note_error("reporter too slow before cutover")
            break
        time.sleep(0.05)

    st, r = api("POST", "/cutover", {"target": "new"})
    if st == 200 and r.get("current_queue") == "new":
        print(f"[cutover] requested: {json.dumps(r.get('cutover', {}))}", flush=True)
    else:
        note_error(f"cutover request failed: st={st} resp={r}")

    cov_done = False
    for _ in range(300):
        st, s = api("GET", "/status")
        cov = s.get("cutover") or {}
        if st == 200 and cov.get("state") == "completed":
            cov_done = True
            print(f"[cutover] completed in {cov.get('duration_ms'):.1f} ms, "
                  f"drained={cov.get('drained')} depths={s.get('queue_depths')}",
                  flush=True)
            break
        time.sleep(0.1)
    if not cov_done:
        note_error("cutover did not complete in time")

    # --- hold two orders in flight so their leases expire AFTER old stops --
    for _ in range(2):
        st, c = api("POST", "/claim", {"lease_ms": 3000, "wait_ms": 1500})
        if st == 200:
            inflight_at_stop.append(c)
            with lock:
                dno = c["dispatch_no"]
                expire_counts[dno] = expire_counts.get(dno, 0) + 1
                stale_tokens.setdefault(dno, []).append(c["lease_token"])
            print(f"[inflight] holding {dno} (lease 3000ms, will expire after "
                  f"old MQ stops)", flush=True)
        else:
            print(f"[inflight] pre-stop claim got st={st} (non-fatal)", flush=True)

    # --- stop the old queue container --------------------------------------
    if STOP_OLD_MQ:
        try:
            res = subprocess.run(["docker", "stop", "-t", "2", OLD_MQ_CONTAINER],
                                 capture_output=True, text=True, timeout=60)
            if res.returncode == 0:
                print(f"[mq] old queue container {OLD_MQ_CONTAINER} stopped", flush=True)
            else:
                note_error(f"docker stop {OLD_MQ_CONTAINER} failed: "
                           f"rc={res.returncode} {res.stderr.strip()}")
        except Exception as e:
            note_error(f"docker stop error: {e}")

    reporter.join(timeout=120)

    # --- everything must drain to DONE --------------------------------------
    deadline = time.time() + GLOBAL_DEADLINE_S
    while True:
        with lock:
            n = len(acks)
        if n >= NUM_ORDERS:
            break
        if time.time() > deadline:
            note_error(f"timeout waiting for completion: acked={n}/{NUM_ORDERS}")
            break
        time.sleep(0.2)
    print(f"[stress] all acks confirmed: {n}/{NUM_ORDERS}", flush=True)

    # --- stale credentials must be rejected and must not mutate state -------
    with lock:
        stale_items = [(d, ts[0]) for d, ts in stale_tokens.items() if d in acks]
    for dno, tok in stale_items:
        st, r = api("POST", "/ack",
                    {"dispatch_no": dno, "lease_token": tok, "trip_level": 9})
        if st == 409:
            bump("stale_rejected")
        else:
            note_error(f"stale token not rejected: dno={dno} st={st} resp={r}")
    print(f"[stale] {counters.get('stale_rejected')}/{len(stale_items)} "
          f"stale tokens correctly rejected", flush=True)

    # --- final reconciliation ------------------------------------------------
    ok = True
    st, rec = api("GET", "/reconcile")
    if st != 200:
        note_error(f"reconcile failed: st={st} resp={rec}")
        ok = False
    else:
        ok = verify_reconcile(rec)

    st, s = api("GET", "/status")
    if st == 200:
        print(f"[status] final: {json.dumps(s)}", flush=True)

    for w in workers:
        w.join(timeout=5)

    with lock:
        errs = list(errors)
        cnt = dict(counters)
    print(f"[summary] counters={json.dumps(cnt, sort_keys=True)}", flush=True)
    if errs:
        print(f"[summary] {len(errs)} error(s):", flush=True)
        for e in errs[:50]:
            print(f"  - {e}", flush=True)
    if ok and not errs:
        print("RESULT: PASS", flush=True)
        return 0
    print("RESULT: FAIL", flush=True)
    return 1


if __name__ == "__main__":
    sys.exit(main())
