"""In-process Redis stand-in for the local simulation.

Implements the list commands the dispatch service uses (LPUSH/BRPOP/RPOP/
LPUSH-drain/LLEN/PING) plus a `kill()` hook that simulates the old queue
container being stopped: every subsequent operation raises RedisError.
"""

import threading
import time


class RedisError(Exception):
    pass


_registry = {}
_registry_lock = threading.Lock()


class Redis:
    def __init__(self, url, **kwargs):
        self.url = url
        self._data = []
        self._cond = threading.Condition()
        self._down = False

    @classmethod
    def from_url(cls, url, **kwargs):
        inst = cls(url, **kwargs)
        with _registry_lock:
            _registry[url] = inst
        return inst

    def _check(self):
        if self._down:
            raise RedisError("connection refused (queue container stopped)")

    def rpush(self, key, value):
        with self._cond:
            self._check()
            self._data.append(value)
            self._cond.notify()

    def lpush(self, key, value):
        with self._cond:
            self._check()
            self._data.insert(0, value)
            self._cond.notify()

    def rpop(self, key):
        with self._cond:
            self._check()
            return self._data.pop() if self._data else None

    def lpop(self, key):
        with self._cond:
            self._check()
            return self._data.pop(0) if self._data else None

    def brpop(self, key, timeout=0):
        with self._cond:
            self._check()
            deadline = time.monotonic() + (timeout or 0)
            while not self._data:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._cond.wait(remaining)
                self._check()
            return (key, self._data.pop())

    def llen(self, key):
        with self._cond:
            self._check()
            return len(self._data)

    def ping(self):
        self._check()
        return True


def kill(url):
    """Simulate `docker stop` of a queue container."""
    with _registry_lock:
        inst = _registry[url]
    with inst._cond:
        inst._down = True
        inst._cond.notify_all()
