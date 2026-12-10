"""Check the emblem module and one extension without a file manager.

The test starts a small server that speaks the same one-line protocol as the
app, then loads the Nautilus extension with a fake Nautilus module.
"""

import importlib.util
import os
import socket
import sys
import tempfile
import threading
import time
import types

HERE = os.path.dirname(os.path.abspath(__file__))


def start_server(port_holder, stop):
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("127.0.0.1", 0))
    server.listen(8)
    port_holder.append(server.getsockname()[1])

    def serve():
        while not stop.is_set():
            try:
                conn, _ = server.accept()
            except OSError:
                return
            with conn:
                request = conn.recv(4096).decode("utf-8", "replace")
                path = request.split(" ", 2)[2].strip() if request.count(" ") >= 2 else ""
                if "good" in path:
                    reply = "synced\n"
                elif "skip" in path:
                    reply = "ignored\n"
                else:
                    reply = "unknown\n"
                conn.sendall(reply.encode())

    threading.Thread(target=serve, daemon=True).start()
    return server


def main():
    tmp = tempfile.mkdtemp(prefix="syncbear-emblems-")
    config = os.path.join(tmp, "syncbear")
    os.makedirs(config)
    ports = []
    stop = threading.Event()
    server = start_server(ports, stop)
    with open(os.path.join(config, "status-endpoint"), "w", encoding="utf-8") as handle:
        handle.write("{} testtoken\n".format(ports[0]))

    os.environ["XDG_CONFIG_HOME"] = tmp
    os.environ["XDG_DATA_HOME"] = os.path.join(tmp, "share")

    sys.path.insert(0, HERE)
    import syncbear_emblem

    assert syncbear_emblem.endpoint_path() == os.path.join(config, "status-endpoint")

    good = "/tmp/good-file.txt"
    assert syncbear_emblem.emblem_for(good) is None, "first call must not block"
    limit = time.time() + 3
    emblem = None
    while time.time() < limit:
        emblem = syncbear_emblem.emblem_for(good)
        if emblem:
            break
        time.sleep(0.05)
    assert emblem == "emblem-syncbear-synced", emblem
    assert syncbear_emblem.emblem_for("/tmp/skip-file.tmp") is None
    time.sleep(0.3)
    assert syncbear_emblem.emblem_for("/tmp/skip-file.tmp") == "emblem-syncbear-ignored"

    # Load the Nautilus extension with a fake file manager.
    fake_gi = types.ModuleType("gi")
    fake_repo = types.ModuleType("gi.repository")

    class FakeGObject:
        def __init__(self, *args, **kwargs):
            pass

    class FakeInfoProvider:
        pass

    fake_repo.GObject = types.SimpleNamespace(GObject=FakeGObject)
    fake_repo.Nautilus = types.SimpleNamespace(InfoProvider=FakeInfoProvider)
    fake_gi.repository = fake_repo
    fake_gi.require_version = lambda *args, **kwargs: None
    sys.modules["gi"] = fake_gi
    sys.modules["gi.repository"] = fake_repo

    spec = importlib.util.spec_from_file_location(
        "syncbear_status_nautilus", os.path.join(HERE, "nautilus", "syncbear_status.py")
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    class Location:
        def __init__(self, path):
            self.path = path

        def get_path(self):
            return self.path

    class Info:
        def __init__(self, path):
            self.path = path
            self.emblems = []
            self.invalidated = 0

        def get_location(self):
            return Location(self.path)

        def add_emblem(self, name):
            self.emblems.append(name)

        def invalidate_extension_info(self):
            self.invalidated += 1

    extension = module.SyncBearStatusExtension()
    pending = Info("/tmp/pending-file.txt")
    extension.update_file_info(pending)
    assert pending.emblems == [], "no emblem before the answer"

    fresh = Info("/tmp/good-fresh.txt")
    extension.update_file_info(fresh)
    assert fresh.emblems == [], "no emblem before the first answer"
    limit = time.time() + 3
    while time.time() < limit and fresh.invalidated == 0:
        time.sleep(0.05)
    assert fresh.invalidated > 0, "the file manager was not told to refresh"
    extension.update_file_info(fresh)
    assert fresh.emblems == ["emblem-syncbear-synced"], fresh.emblems

    outside = Info("/etc/hostname")
    extension.update_file_info(outside)
    time.sleep(0.3)
    extension.update_file_info(outside)
    assert outside.emblems == [], "unknown paths get no emblem"

    stop.set()
    server.close()
    print("selftest ok")


if __name__ == "__main__":
    main()
