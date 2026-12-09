"""In-process Redis stand-in for the local simulation.

Implements the list commands the dispatch service uses (LPUSH/BRPOP/RPOP/
LPUSH-drain/LLEN/PING) plus a `kill()` hook that simulates the old queue
container being stopped: every subsequent operation raises RedisError.

`hang()` simulates a container that is up but stuck (process alive, TCP
accepted, no replies): every operation blocks for the client's socket timeout
and then raises a timeout error, exactly like a real stuck redis with
socket_timeout set. The timeout is paid *outside* the data lock, so concurrent
clients each time out independently, like real hung sockets.
"""

import threading
import time


class RedisError(Exception):
    pass


_registry = {}
_registry_lock = threading.Lock()
_DEFAULT_SOCKET_TIMEOUT = 0.4


class Redis:
    def __init__(self, url, **kwargs):
        self.url = url
        self._data = []
        self._cond = threading.Condition()
        self._down = False
        self._hung = False
        self._socket_timeout = kwargs.get("socket_timeout") or _DEFAULT_SOCKET_TIMEOUT

    @classmethod
    def from_url(cls, url, **kwargs):
        inst = cls(url, **kwargs)
        with _registry_lock:
            _registry[url] = inst
        return inst

    def _check_down(self):
        if self._down:
            raise RedisError("connection refused (queue container stopped)")

    def _check_hang(self):
        if self._hung:
            # Stuck container: hang until the socket timeout, then fail.
            time.sleep(self._socket_timeout)
            raise RedisError("socket timeout (queue container hung)")

    def rpush(self, key, value):
        self._check_hang()
        with self._cond:
            self._check_down()
            self._data.append(value)
            self._cond.notify()

    def lpush(self, key, value):
        self._check_hang()
        with self._cond:
            self._check_down()
            self._data.insert(0, value)
            self._cond.notify()

    def rpop(self, key):
        self._check_hang()
        with self._cond:
            self._check_down()
            return self._data.pop() if self._data else None

    def lpop(self, key):
        self._check_hang()
        with self._cond:
            self._check_down()
            return self._data.pop(0) if self._data else None

    def brpop(self, key, timeout=0):
        self._check_hang()
        with self._cond:
            self._check_down()
            deadline = time.monotonic() + (timeout or 0)
            while not self._data:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._cond.wait(remaining)
                self._check_down()
            return (key, self._data.pop())

    def llen(self, key):
        self._check_hang()
        with self._cond:
            self._check_down()
            return len(self._data)

    def ping(self):
        self._check_hang()
        self._check_down()
        return True


def kill(url):
    """Simulate `docker stop` of a queue container."""
    with _registry_lock:
        inst = _registry[url]
    with inst._cond:
        inst._down = True
        inst._cond.notify_all()


def hang(url, hung=True):
    """Simulate a stuck container: operations block until the socket timeout."""
    with _registry_lock:
        inst = _registry[url]
    with inst._cond:
        inst._hung = hung
        inst._cond.notify_all()
