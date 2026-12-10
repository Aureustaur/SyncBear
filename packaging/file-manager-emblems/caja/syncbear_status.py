"""SyncBear status emblems for Caja."""

import os
import sys

import gi

_share = os.environ.get("XDG_DATA_HOME") or os.path.join(os.path.expanduser("~"), ".local", "share")
for _dir in (os.path.join(_share, "syncbear"), "/usr/share/syncbear"):
    if os.path.isdir(_dir) and _dir not in sys.path:
        sys.path.insert(0, _dir)

import syncbear_emblem  # noqa: E402

for version in ("2.0", "1.0"):
    try:
        gi.require_version("Caja", version)
        break
    except ValueError:
        continue

from gi.repository import Caja, GObject  # noqa: E402

SyncBearStatusExtension = syncbear_emblem.make_extension(GObject.GObject, Caja.InfoProvider)
