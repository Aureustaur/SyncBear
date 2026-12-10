#!/usr/bin/env bash
# Build the Dolphin overlay plugin and install it where Dolphin looks.
#
# Dolphin reads overlay plugins only from Qt's plugin folders. This Qt build
# reads /usr/lib/qt6/plugins, so the install needs admin rights:
#
#   sudo scripts/install-dolphin-overlay.sh
#
# The script checks at the end that Dolphin will find the new copy.
set -euo pipefail

for arg in "$@"; do
    case "$arg" in
        -h|--help)
            sed -n '2,9p' "$0"
            exit 0
            ;;
        *)
            echo "Unknown option: $arg"
            echo "This script takes no options. Run it with sudo."
            exit 2
            ;;
    esac
done

root="$(cd "$(dirname "$0")/.." && pwd)"
build="${root}/target/dolphin-overlay-build"
probe="${build}/overlay-probe"
plugin_name="libsyncbearoverlayplugin.so"
prefix="/usr"
plugin_dir="${prefix}/lib/qt6/plugins/kf6/overlayicon"

if [ "$(id -u)" -ne 0 ]; then
    echo "Dolphin reads overlay plugins only from Qt's plugin folder:"
    echo "    ${plugin_dir}"
    echo
    echo "This install needs admin rights. Run it again with:"
    echo "    sudo $0"
    echo
    echo "A user copy does not help: this Qt build does not look in ~/.local."
    exit 1
fi

cmake -S "${root}/packaging/kde-overlay-plugin" -B "${build}" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX="${prefix}"
cmake --build "${build}" -j"$(nproc)"
cmake --install "${build}"

icons="${prefix}/share/icons/hicolor"
if command -v gtk-update-icon-cache >/dev/null 2>&1 && [ -d "${icons}" ]; then
    gtk-update-icon-cache -f -t "${icons}" >/dev/null 2>&1 || true
fi
# A root build must not leave root-owned files in the project.
owner="${SUDO_UID:-$(stat -c %u "${root}")}"
chown -R "${owner}:${owner}" "${build}" 2>/dev/null || true

# Check that Dolphin will find this copy.
# The probe opens no window, so a root shell without a display can run it too.
found_line="$(QT_QPA_PLATFORM=offscreen "${probe}" 2>/dev/null | grep "${plugin_name}" | head -1 || true)"
found_path="${found_line##*-> }"
if [ -n "${found_line}" ] && [ "${found_path}" = "${plugin_dir}/${plugin_name}" ]; then
    echo "Dolphin will load the plugin:"
    echo "    ${found_path}"
    echo "Restart Dolphin to load it."
else
    echo "Installed into ${plugin_dir}, but Dolphin does not read that copy."
    if [ -n "${found_path}" ]; then
        echo "It reads this copy instead: ${found_path}"
    else
        echo "It found no SyncBear plugin at all."
    fi
    echo "Check that this file exists: ${plugin_dir}/${plugin_name}"
    exit 1
fi
