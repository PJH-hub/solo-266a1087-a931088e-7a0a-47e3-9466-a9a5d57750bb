"""In-process psycopg2 stand-in for the local simulation.

Implements the exact semantics of the fixed set of SQL statements issued by
dispatch/app.py against an in-memory orders table, under a single lock (which
gives the conditional UPDATEs the same atomicity Postgres row locks provide).
"""

import threading
import types
from datetime import datetime, timedelta, timezone


class OperationalError(Exception):
    pass


_LOCK = threading.RLock()
_ROWS = []
_NEXT_ID = 1
_SEQ = 0


def _now():
    return datetime.now(timezone.utc)


def _norm(sql):
    return " ".join(sql.split()).upper()


def _claim_cols(r):
    return {k: r[k] for k in
            ("dispatch_no", "station_id", "rec_seq", "channel", "peak_mv",
             "lease_expires_at")}


class RealDictCursor:
    pass


class Cursor:
    def __init__(self, dict_cursor):
        self._dict = dict_cursor
        self._results = []
        self.rowcount = 0

    def execute(self, sql, params=None):
        params = params or ()
        with _LOCK:
            self._dispatch(_norm(sql), params)
        return self

    def _dispatch(self, s, p):
        global _NEXT_ID, _SEQ
        self._results = []
        self.rowcount = 0

        if s.startswith("CREATE TABLE") or "CREATE SEQUENCE" in s:
            return

        if s.startswith("SELECT NEXTVAL('DISPATCH_SEQ')"):
            _SEQ += 1
            self._results = [{"n": _SEQ}]
            return

        if s.startswith("INSERT INTO ORDERS"):
            dno, station, seq, channel, peak = p
            for r in _ROWS:
                if ((r["station_id"] == station and r["rec_seq"] == seq)
                        or r["dispatch_no"] == dno):
                    return  # ON CONFLICT DO NOTHING
            _ROWS.append({
                "id": _NEXT_ID, "dispatch_no": dno, "station_id": station,
                "rec_seq": seq, "channel": channel, "peak_mv": peak,
                "status": "PENDING", "trip_level": None, "lease_token": None,
                "lease_expires_at": None,
                "created_at": _now(), "updated_at": _now(),
            })
            _NEXT_ID += 1
            self._results = [{"dispatch_no": dno}]
            self.rowcount = 1
            return

        if s.startswith("SELECT * FROM ORDERS WHERE STATION_ID=%S AND REC_SEQ=%S"):
            station, seq = p
            self._results = [dict(r) for r in _ROWS
                             if r["station_id"] == station and r["rec_seq"] == seq]
            return

        if s.startswith("UPDATE ORDERS SET STATUS='CLAIMED'"):
            token, lease_s, dno = p
            for r in _ROWS:
                if r["dispatch_no"] == dno and r["status"] == "PENDING":
                    r["status"] = "CLAIMED"
                    r["lease_token"] = token
                    r["lease_expires_at"] = _now() + timedelta(seconds=lease_s)
                    r["updated_at"] = _now()
                    self._results = [_claim_cols(r)]
                    self.rowcount = 1
                    return
            return

        if s.startswith("UPDATE ORDERS O SET STATUS='CLAIMED'"):
            token, lease_s = p
            for r in sorted(_ROWS, key=lambda x: x["id"]):
                if r["status"] == "PENDING":
                    r["status"] = "CLAIMED"
                    r["lease_token"] = token
                    r["lease_expires_at"] = _now() + timedelta(seconds=lease_s)
                    r["updated_at"] = _now()
                    self._results = [_claim_cols(r)]
                    self.rowcount = 1
                    return
            return

        if s.startswith("UPDATE ORDERS SET STATUS='DONE'"):
            level, dno, token = p
            for r in _ROWS:
                if r["dispatch_no"] == dno:
                    if (r["status"] == "CLAIMED"
                            and r["lease_token"] == token
                            and r["lease_expires_at"] is not None
                            and r["lease_expires_at"] > _now()):
                        r["status"] = "DONE"
                        r["trip_level"] = level
                        r["lease_token"] = None
                        r["lease_expires_at"] = None
                        r["updated_at"] = _now()
                        self.rowcount = 1
                    return
            return

        if s.startswith("SELECT STATUS, TRIP_LEVEL FROM ORDERS WHERE DISPATCH_NO=%S"):
            (dno,) = p
            self._results = [{"status": r["status"], "trip_level": r["trip_level"]}
                             for r in _ROWS if r["dispatch_no"] == dno]
            return

        if s.startswith("SELECT STATUS, COUNT(*) FROM ORDERS GROUP BY STATUS"):
            counts = {}
            for r in _ROWS:
                counts[r["status"]] = counts.get(r["status"], 0) + 1
            self._results = sorted(counts.items())
            return

        if s.startswith("SELECT DISPATCH_NO, STATION_ID, REC_SEQ, CHANNEL, PEAK_MV,"
                        " STATUS, TRIP_LEVEL FROM ORDERS ORDER BY ID"):
            cols = ("dispatch_no", "station_id", "rec_seq", "channel",
                    "peak_mv", "status", "trip_level")
            self._results = [{k: r[k] for k in cols}
                             for r in sorted(_ROWS, key=lambda x: x["id"])]
            return

        if s.startswith("UPDATE ORDERS SET STATUS='PENDING'"):
            now = _now()
            expired = []
            for r in _ROWS:
                if (r["status"] == "CLAIMED"
                        and r["lease_expires_at"] is not None
                        and r["lease_expires_at"] <= now):
                    r["status"] = "PENDING"
                    r["lease_token"] = None
                    r["lease_expires_at"] = None
                    r["updated_at"] = now
                    expired.append((r["dispatch_no"],))
            self._results = expired
            self.rowcount = len(expired)
            return

        raise AssertionError(f"fake_pg: unhandled SQL: {s}")

    def fetchone(self):
        return self._results[0] if self._results else None

    def fetchall(self):
        return list(self._results)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class Connection:
    def cursor(self, cursor_factory=None):
        return Cursor(cursor_factory is RealDictCursor)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


def connect(dsn=None, **kwargs):
    return Connection()


class ThreadedConnectionPool:
    def __init__(self, minconn, maxconn, dsn=None, **kwargs):
        pass

    def getconn(self):
        return Connection()

    def putconn(self, conn):
        pass


pool = types.ModuleType("psycopg2.pool")
pool.ThreadedConnectionPool = ThreadedConnectionPool

extras = types.ModuleType("psycopg2.extras")
extras.RealDictCursor = RealDictCursor
