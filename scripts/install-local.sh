#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SYSTEM_INSTALL=false
ENABLE_AUTOSTART=false
WATCH_BUILDS=false
SKIP_BUILD=false

for arg in "$@"; do
  case "$arg" in
    --system)
      SYSTEM_INSTALL=true
      ;;
    --enable-autostart)
      ENABLE_AUTOSTART=true
      ;;
    --watch-builds)
      WATCH_BUILDS=true
      ;;
    --skip-build)
      SKIP_BUILD=true
      ;;
    -h|--help)
      cat <<'EOF'
Usage: scripts/install-local.sh [--system] [--enable-autostart] [--watch-builds] [--skip-build]

Options:
  --system            Install into /usr/local/bin and /usr/share (requires root/sudo)
  --enable-autostart  Install and enable systemd --user syncbear.service
  --watch-builds      Install and enable systemd --user path watcher to keep ~/.local/bin in sync with target/release
  --skip-build        Skip running cargo build --release --workspace
EOF
      exit 0
      ;;
    *)
      echo "Unknown argument: $arg" >&2
      exit 2
      ;;
  esac
done

cd "$ROOT_DIR"
if ! $SKIP_BUILD; then
  echo "Building SyncBear release binaries..."
  cargo build --release --workspace
fi

if $SYSTEM_INSTALL; then
  BIN_DIR="/usr/local/bin"
  APP_DIR="/usr/local/share/applications"
  ICON_DIR="/usr/local/share/icons/hicolor/256x256/apps"
else
  BIN_DIR="${HOME}/.local/bin"
  APP_DIR="${HOME}/.local/share/applications"
  ICON_DIR="${HOME}/.local/share/icons/hicolor/256x256/apps"
fi

mkdir -p "$BIN_DIR" "$APP_DIR" "$ICON_DIR"

install -Dm755 "target/release/syncbear" "$BIN_DIR/syncbear"
install -Dm755 "target/release/syncbear-gui" "$BIN_DIR/syncbear-gui"

if command -v magick >/dev/null 2>&1; then
  magick "assets/syncbear-icon.png" -resize 256x256 "$ICON_DIR/syncbear.png"
elif command -v python3 >/dev/null 2>&1 && python3 -c "import PIL" >/dev/null 2>&1; then
  python3 - "$ROOT_DIR/assets/syncbear-icon.png" "$ICON_DIR/syncbear.png" <<'PY'
import sys
from PIL import Image
im = Image.open(sys.argv[1]).convert("RGBA").resize((256, 256), Image.Resampling.LANCZOS)
im.save(sys.argv[2], "PNG")
PY
else
  install -Dm644 "assets/syncbear-icon.png" "$ICON_DIR/syncbear.png"
fi

if $SYSTEM_INSTALL; then
  install -Dm644 "packaging/syncbear.desktop" "$APP_DIR/syncbear.desktop"
else
  sed "s|^Exec=syncbear-gui$|Exec=${BIN_DIR}/syncbear-gui|" "packaging/syncbear.desktop" > "$APP_DIR/syncbear.desktop"
  chmod 644 "$APP_DIR/syncbear.desktop"
fi

if command -v update-desktop-database >/dev/null 2>&1; then
  update-desktop-database "$APP_DIR" >/dev/null 2>&1 || true
fi
if command -v gtk-update-icon-cache >/dev/null 2>&1; then
  gtk-update-icon-cache -f -t "$(dirname "$(dirname "$ICON_DIR")")" >/dev/null 2>&1 || true
fi

UNIT_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"

if $ENABLE_AUTOSTART; then
  mkdir -p "$UNIT_DIR"
  cat > "$UNIT_DIR/syncbear.service" <<EOF
[Unit]
Description=SyncBear RAM-Capped Sync Runner
After=network-online.target

[Service]
Type=simple
ExecStart=${BIN_DIR}/syncbear-gui
Restart=on-failure
RestartSec=5
# A scan of a big tree can grow past the RAM budget alone, so keep the process
# below this ceiling. Only SyncBear is restarted when it goes over; the rest of
# the machine stays up instead of meeting the system-wide OOM killer.
MemoryHigh=2G
MemoryMax=3G
MemorySwapMax=1G

[Install]
WantedBy=default.target
EOF
  systemctl --user daemon-reload
  systemctl --user enable --now syncbear.service
fi

if $WATCH_BUILDS; then
  if $SYSTEM_INSTALL; then
    echo "Warning: --watch-builds only installs user-local binaries into ~/.local/bin" >&2
  fi
  mkdir -p "$UNIT_DIR" "${XDG_STATE_HOME:-$HOME/.local/state}/syncbear"
  cat > "$UNIT_DIR/syncbear-local-install.path" <<EOF
[Unit]
Description=Watch SyncBear release builds
Wants=syncbear-local-install.service

[Path]
PathChanged=${ROOT_DIR}/target/release/syncbear
PathModified=${ROOT_DIR}/target/release/syncbear
PathChanged=${ROOT_DIR}/target/release/syncbear-gui
PathModified=${ROOT_DIR}/target/release/syncbear-gui
Unit=syncbear-local-install.service

[Install]
WantedBy=default.target
EOF
  cat > "$UNIT_DIR/syncbear-local-install.service" <<EOF
[Unit]
Description=Install the newest SyncBear release build

[Service]
Type=oneshot
ExecStart="${ROOT_DIR}/scripts/auto-install-built.sh"
StandardOutput=append:${XDG_STATE_HOME:-$HOME/.local/state}/syncbear/auto-install.log
StandardError=append:${XDG_STATE_HOME:-$HOME/.local/state}/syncbear/auto-install.log
EOF
  systemctl --user daemon-reload
  systemctl --user enable --now syncbear-local-install.path
fi

echo "Installed SyncBear binaries to ${BIN_DIR}, desktop entry to ${APP_DIR}/syncbear.desktop, and icon to ${ICON_DIR}/syncbear.png"
