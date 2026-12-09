#!/usr/bin/env bash
# Copy finished SyncBear release builds to the local launcher destination.
# Called by the systemd path unit; it does not build and cannot loop on itself.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
state="${XDG_STATE_HOME:-${HOME}/.local/state}/syncbear"
pause_file="${state}/auto-install.paused"
log_file="${state}/auto-install.log"
lock_file="${state}/auto-install.lock"
install_dir="${SYNCBEAR_INSTALL_DIR:-${HOME}/.local/bin}"
app_dir="${XDG_DATA_HOME:-${HOME}/.local/share}/applications"
icon_dir="${XDG_DATA_HOME:-${HOME}/.local/share}/icons/hicolor/256x256/apps"

mkdir -p "${state}"
exec >>"${log_file}" 2>&1

if [ -e "${pause_file}" ]; then
    echo "[$(date -Is)] release build changed; install paused"
    exit 0
fi

binaries=("syncbear" "syncbear-gui")
for bin in "${binaries[@]}"; do
    src="${root}/target/release/${bin}"
    if [ ! -x "${src}" ]; then
        echo "[$(date -Is)] release build missing (${src}); skipping"
        exit 0
    fi
done

# Wait until the linker has stopped writing both binaries.
for bin in "${binaries[@]}"; do
    src="${root}/target/release/${bin}"
    previous=""
    for _ in 1 2 3; do
        current="$(stat -c '%s:%Y' "${src}")"
        if [ "${current}" = "${previous}" ]; then
            break
        fi
        previous="${current}"
        sleep 1
    done
done

exec 8>"${lock_file}"
flock -w 120 8

mkdir -p "${install_dir}" "${app_dir}" "${icon_dir}"

for bin in "${binaries[@]}"; do
    src="${root}/target/release/${bin}"
    dst="${install_dir}/${bin}"
    if cmp -s "${src}" "${dst}" 2>/dev/null; then
        echo "[$(date -Is)] ${dst} already current"
        continue
    fi
    if [ -e "${dst}" ] && [ "${dst}" -nt "${src}" ]; then
        echo "[$(date -Is)] ${dst} is newer than release build; skip"
        continue
    fi
    temporary="${dst}.new.$$"
    trap 'rm -f "${temporary}"' EXIT
    install -m755 "${src}" "${temporary}"
    mv -f "${temporary}" "${dst}"
    trap - EXIT
    echo "[$(date -Is)] installed ${dst} from release build"
done

desktop_src="${root}/packaging/syncbear.desktop"
desktop_dst="${app_dir}/syncbear.desktop"
if [ -f "${desktop_src}" ] && { [ ! -f "${desktop_dst}" ] || [ "${desktop_src}" -nt "${desktop_dst}" ]; }; then
    sed "s|^Exec=syncbear-gui$|Exec=${install_dir}/syncbear-gui|" "${desktop_src}" > "${desktop_dst}"
    chmod 644 "${desktop_dst}"
    echo "[$(date -Is)] updated ${desktop_dst}"
fi

icon_src="${root}/assets/syncbear-icon.png"
icon_dst="${icon_dir}/syncbear.png"
if [ -f "${icon_src}" ] && { [ ! -f "${icon_dst}" ] || [ "${icon_src}" -nt "${icon_dst}" ]; }; then
    if command -v magick >/dev/null 2>&1; then
        magick "${icon_src}" -resize 256x256 "${icon_dst}"
    elif command -v python3 >/dev/null 2>&1 && python3 -c "import PIL" >/dev/null 2>&1; then
        python3 - "${icon_src}" "${icon_dst}" <<'PY'
import sys
from PIL import Image
im = Image.open(sys.argv[1]).convert("RGBA").resize((256, 256), Image.Resampling.LANCZOS)
im.save(sys.argv[2], "PNG")
PY
    else
        install -Dm644 "${icon_src}" "${icon_dst}"
    fi
    echo "[$(date -Is)] updated ${icon_dst}"
fi
