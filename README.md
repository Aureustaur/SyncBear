# SyncBear

A zero-bloat, strictly RAM-capped multi-provider and local/NAS sync engine with a CLI (`syncbear`), native Rust desktop GUI (`syncbear-gui` via `eframe`/`egui`), KDE Plasma 6 system theme integration, native XDG folder pickers, system tray integration, and `systemd` user autostart.

## Features

- **Strict Memory Ceiling (`RamBudget`)**: Bounded transfer concurrency and fixed-size chunked streaming via `BufferPool` so large files never load into RAM.
- **Three-Way State Tracking**: SQLite WAL (`state.db`) baseline comparison supporting `Bidirectional`, `UploadOnly`, and `DownloadOnly` sync with conflict-copy preservation.
- **Multi-Provider Support**:
  - **Nextcloud** (WebDAV `PROPFIND`, `MKCOL`, streaming `GET`/`PUT`, `DELETE`, Login Flow v2 browser sign-in, Secret Service `keyring` credentials)
  - **Google Drive** (Drive REST API v3 paginated listing, streaming download, resumable chunked upload, rate-limit backoff, PKCE OAuth2 browser sign-in)
  - **NAS / SMB & Local** (mount verification via `/proc/mounts` so unmounted shares pause safely without deleting files)
  - **Dropbox** (selectable endpoint option with credential-gated stub)
- **Real-Time & Headless Sync**: Debounced filesystem watcher (`notify`), live per-pair progress bars, activity log, dry-run preview (`--dry-run`), and headless `syncbear daemon` mode.
- **Desktop & System Integration**: Follows KDE Plasma / XDG Desktop Portal light/dark schemes and accent colors (`System / Light / Dark`), native Dolphin/XDG folder & remote folder browsers, StatusNotifierItem (`ksni`) tray menu, and `systemd` user service management.

## Building & Testing

```bash
cargo check --workspace
cargo test --workspace
cargo build --release --workspace
```

## Quick Start

```bash
# Interactive setup wizard
syncbear wizard

# Test endpoint connectivity & credentials
syncbear pair test --all

# Preview planned transfers without touching files or state.db
syncbear pair run --all --dry-run

# Run a configured sync pair (or --all)
syncbear pair run --all

# Run headless background sync daemon (filesystem watcher + periodic timer)
syncbear daemon --interval-secs 60

# Launch the desktop GUI
syncbear-gui
```

## Local Install & Build Auto-Sync (Arch / CachyOS)

```bash
./scripts/install-local.sh --watch-builds
```
