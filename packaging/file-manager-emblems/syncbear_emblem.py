"""Status emblems for Nautilus, Nemo and Caja.

Each file manager asks ``emblem_for()`` for every visible file, on the main
thread. That call must be quick, so it answers from a cache. A background
thread asks the SyncBear app, and a listener tells the file manager to ask
again when a new answer is ready.
"""

import os
import socket
import threading
import time
from collections import deque

SOCKET_TIMEOUT = 0.4
FRESH_SECONDS = 4.0
MAX_CACHE = 20000
# File managers hand over one info object per visible file. Keep the last few
# thousand so an answer can refresh them, and drop the old ones.
MAX_FILES = 2000

EMBLEMS = {
    "synced": "emblem-syncbear-synced",
    "pending": "emblem-syncbear-pending",
    "syncing": "emblem-syncbear-syncing",
    "conflict": "emblem-syncbear-conflict",
    "error": "emblem-syncbear-error",
    "ignored": "emblem-syncbear-ignored",
}

_cache = {}  # path -> (time, emblem or None)
_queued = set()
_queue = deque()
_lock = threading.Condition()
_listeners = []
_thread = None
_endpoint = {"port": None, "token": None}


def endpoint_path():
    base = os.environ.get("XDG_CONFIG_HOME") or os.path.join(os.path.expanduser("~"), ".config")
    return os.path.join(base, "syncbear", "status-endpoint")


def add_listener(callback):
    """The file manager calls this once and gets a path when an answer is ready."""
    _listeners.append(callback)


def emblem_for(path):
    """The emblem name for one path, or None. Never blocks."""
    if not path or "\n" in path:
        return None

    entry = _cache.get(path)
    if entry is not None and time.monotonic() - entry[0] < FRESH_SECONDS:
        return entry[1]

    _enqueue(path)
    return entry[1] if entry is not None else None


def _enqueue(path):
    with _lock:
        if path in _queued:
            return
        _queued.add(path)
        _queue.append(path)
        _start_worker()
        _lock.notify()


def _start_worker():
    global _thread
    if _thread is None or not _thread.is_alive():
        _thread = threading.Thread(target=_run, name="syncbear-emblems", daemon=True)
        _thread.start()


def _run():
    while True:
        with _lock:
            while not _queue:
                _lock.wait()
            path = _queue.popleft()

        emblem = _lookup(path)

        with _lock:
            _cache[path] = (time.monotonic(), emblem)
            _queued.discard(path)
            if len(_cache) > MAX_CACHE:
                _cache.clear()
        _notify(path)


def _read_endpoint():
    try:
        with open(endpoint_path(), "r", encoding="utf-8") as handle:
            parts = handle.read().split()
    except OSError:
        return None
    if len(parts) < 2:
        return None
    try:
        port = int(parts[0])
    except ValueError:
        return None
    if not 0 < port < 65536:
        return None
    return port, parts[1]


def _ask(path, port, token):
    """The state name from the app, or None when it does not answer."""
    line = "GET {} {}\n".format(token, path)
    data = b""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(SOCKET_TIMEOUT)
            sock.connect(("127.0.0.1", port))
            sock.sendall(line.encode("utf-8", "surrogateescape"))
            while not data.endswith(b"\n") and len(data) < 256:
                chunk = sock.recv(256)
                if not chunk:
                    break
                data += chunk
    except OSError:
        return None

    text = data.decode("utf-8", "replace").strip()
    if not text or text.startswith("ERR"):
        return None
    return text


def _lookup(path):
    port, token = _endpoint["port"], _endpoint["token"]
    state = _ask(path, port, token) if port else None
    if state is None:
        fresh = _read_endpoint()
        if fresh is None:
            return None
        _endpoint["port"], _endpoint["token"] = fresh
        state = _ask(path, *fresh)
    if state is None:
        return None
    return EMBLEMS.get(state)


def make_extension(gobject_type, info_provider):
    """Build the extension class for one file manager.

    The class reports an emblem for each file the manager shows, and asks the
    manager to refresh a file when a new answer for it arrives.
    """

    class Extension(gobject_type, info_provider):
        def __init__(self):
            super().__init__()
            self._files = {}
            add_listener(self._refresh)

        def _refresh(self, path):
            info = self._files.get(path)
            if info is not None:
                try:
                    info.invalidate_extension_info()
                except Exception:
                    pass

        def update_file_info(self, file_info):
            try:
                path = file_info.get_location().get_path()
            except Exception:
                return
            if not path:
                return
            if len(self._files) > MAX_FILES:
                self._files.clear()
            self._files[path] = file_info
            emblem = emblem_for(path)
            if emblem:
                file_info.add_emblem(emblem)

    return Extension


def _notify(path):
    if not _listeners:
        return

    def call():
        for listener in list(_listeners):
            try:
                listener(path)
            except Exception:
                pass
        return False

    try:
        from gi.repository import GLib

        GLib.idle_add(call)
    except Exception:
        call()
