"""Minimal flask stand-in for the local simulation (no third-party deps).

Only the surface dispatch/app.py uses: Flask (route decorators, logger),
jsonify, request.get_json.
"""

import logging
import threading

_local = threading.local()


def set_body(body):
    _local.body = body


class _Request:
    def get_json(self, force=False, silent=False):
        return getattr(_local, "body", None)


request = _Request()


class Response:
    def __init__(self, payload):
        self.payload = payload


def jsonify(payload=None, **kwargs):
    return Response(payload if payload is not None else kwargs)


class Flask:
    def __init__(self, name):
        self.name = name
        self.routes = {}
        self.logger = logging.getLogger(name)

    def _register(self, method, path):
        def deco(fn):
            self.routes[(method, path)] = fn
            return fn
        return deco

    def post(self, path):
        return self._register("POST", path)

    def get(self, path):
        return self._register("GET", path)

    def run(self, **kwargs):
        raise RuntimeError("use tests/sim/run_sim.py to serve the app")
