#!/usr/bin/env bash
# Install the SyncBear status emblems for GNOME Files (Nautilus), Nemo and Caja.
#
# This writes only to your home folder, so it needs no admin rights.
# The badge icons come from the Dolphin installer:
#     sudo scripts/install-dolphin-overlay.sh
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
data="${XDG_DATA_HOME:-$HOME/.local/share}"
python=python3

icons="/usr/share/icons/hicolor/scalable/emblems/emblem-syncbear-synced.svg"
if [ ! -f "${icons}" ]; then
    echo "Note: the badge icons are not installed yet."
    echo "Install them first: sudo ${root}/scripts/install-dolphin-overlay.sh"
fi

check() {
    "${python}" -c "import py_compile, sys; py_compile.compile(sys.argv[1], doraise=True)" "$1"
}

install -Dm644 "${root}/packaging/file-manager-emblems/syncbear_emblem.py" \
    "${data}/syncbear/syncbear_emblem.py"
check "${data}/syncbear/syncbear_emblem.py"
echo "Shared module: ${data}/syncbear/syncbear_emblem.py"

# manager:typelib:version
for entry in nautilus:Nautilus:4.0 nemo:Nemo:3.0 caja:Caja:2.0; do
    manager="${entry%%:*}"
    rest="${entry#*:}"
    typelib="${rest%%:*}"
    version="${rest##*:}"
    if ! command -v "${manager}" >/dev/null 2>&1; then
        echo "${manager} is not installed, so nothing was copied for it."
        continue
    fi
    target="${data}/${manager}-python/extensions/syncbear_status.py"
    install -Dm644 "${root}/packaging/file-manager-emblems/${manager}/syncbear_status.py" "${target}"
    check "${target}"
    echo "${manager}: ${target}"
    "${python}" -c "import gi; gi.require_version('${typelib}', '${version}')" >/dev/null 2>&1 \
        || echo "  Warning: the ${manager} Python binding is missing (package ${manager}-python)."
done

echo "Restart the file manager to load the emblems."
