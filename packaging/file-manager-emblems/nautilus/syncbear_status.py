"""SyncBear status emblems for GNOME Files (Nautilus)."""

import os
import sys

import gi

_share = os.environ.get("XDG_DATA_HOME") or os.path.join(os.path.expanduser("~"), ".local", "share")
for _dir in (os.path.join(_share, "syncbear"), "/usr/share/syncbear"):
    if os.path.isdir(_dir) and _dir not in sys.path:
        sys.path.insert(0, _dir)

import syncbear_emblem  # noqa: E402

for version in ("4.0", "3.0"):
    try:
        gi.require_version("Nautilus", version)
        break
    except ValueError:
        continue

from gi.repository import GObject, Nautilus  # noqa: E402

SyncBearStatusExtension = syncbear_emblem.make_extension(GObject.GObject, Nautilus.InfoProvider)
