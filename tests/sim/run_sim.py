"""Local end-to-end simulation of the whole scenario, without Docker.

Injects in-process stand-ins for flask / redis / psycopg2, imports the real
dispatch/app.py, serves it over real HTTP (stdlib), then runs the real
stress/stress.py client against it. When the cutover reports completion, the
fake old queue is "stopped" (all its operations start failing), exactly like
`docker stop gsb-mq-old` in the containerized run.

Usage:  python3 tests/sim/run_sim.py
Exit code 0 = client reported PASS.
"""

import json
import os
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
sys.path.insert(0, HERE)

import fake_flask  # noqa: E402
import fake_pg  # noqa: E402
import fake_redis  # noqa: E402

sys.modules["flask"] = fake_flask
sys.modules["redis"] = fake_redis
sys.modules["psycopg2"] = fake_pg
sys.modules["psycopg2.pool"] = fake_pg.pool
sys.modules["psycopg2.extras"] = fake_pg.extras

os.environ["DB_DSN"] = "fake"
os.environ["REDIS_OLD_URL"] = "redis://fake-old/0"
os.environ["REDIS_NEW_URL"] = "redis://fake-new/0"
os.environ.setdefault("SWEEP_INTERVAL_MS", "100")

sys.path.insert(0, os.path.join(ROOT, "dispatch"))
import app as dispatch  # noqa: E402


class Handler(BaseHTTPRequestHandler):
    def _handle(self, method):
        path = self.path.split("?", 1)[0]
        view = dispatch.app.routes.get((method, path))
        if view is None:
            self._send(404, {"error": "not_found"})
            return
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        fake_flask.set_body(json.loads(raw) if raw else None)
        try:
            result = view()
        except Exception as exc:  # surface server bugs as 500s
            self._send(500, {"error": f"internal: {exc!r}"})
            return
        if isinstance(result, tuple):
            resp, code = result
        else:
            resp, code = result, 200
        self._send(code, resp.payload)

    def _send(self, code, obj):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self._handle("GET")

    def do_POST(self):
        self._handle("POST")

    def log_message(self, *args):
        pass


def watch_and_stop_old_queue():
    """Once the cutover completes, 'stop' the old queue container."""
    deadline = time.time() + 300
    while time.time() < deadline:
        with dispatch.state_lock:
            cov = dispatch.state["cutover"]
            done = bool(cov and cov["state"] == "completed")
        if done:
            time.sleep(0.3)  # let the client take its in-flight claims first
            fake_redis.kill(os.environ["REDIS_OLD_URL"])
            print("[sim] old queue container stopped (simulated docker stop)",
                  flush=True)
            return
        time.sleep(0.05)


def main():
    port = int(os.environ.get("SIM_PORT", "18000"))
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    threading.Thread(target=watch_and_stop_old_queue, daemon=True).start()
    print(f"[sim] dispatch sim listening on 127.0.0.1:{port}", flush=True)

    env = dict(os.environ)
    env.update({
        "DISPATCH_URL": f"http://127.0.0.1:{port}",
        "STOP_OLD_MQ": "0",          # the sim stops the fake old queue itself
        "NUM_ORDERS": os.environ.get("SIM_ORDERS", "120"),
        "WORKERS": os.environ.get("SIM_WORKERS", "8"),
        "SEED": os.environ.get("SIM_SEED", "42"),
        "GLOBAL_DEADLINE_S": "120",
    })
    stress = os.path.join(ROOT, "stress", "stress.py")
    try:
        proc = subprocess.run([sys.executable, stress], env=env, timeout=300)
        rc = proc.returncode
    except subprocess.TimeoutExpired:
        print("[sim] stress client timed out", flush=True)
        rc = 1
    print(f"[sim] stress client exited rc={rc}", flush=True)
    server.shutdown()
    return rc


if __name__ == "__main__":
    sys.exit(main())
