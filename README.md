# SyncBear

A zero-bloat, strictly RAM-capped multi-provider and local/NAS sync engine with a CLI (`syncbear`), native Rust desktop GUI (`syncbear-gui` via `eframe`/`egui`), KDE/Linux system tray integration, and `systemd` user autostart.

## Features

- **Strict Memory Ceiling (`RamBudget`)**: Bounded transfer concurrency and fixed-size chunked streaming via `BufferPool` so large files never load into RAM.
- **Three-Way State Tracking**: SQLite WAL (`state.db`) baseline comparison supporting `Bidirectional`, `UploadOnly`, and `DownloadOnly` sync with conflict-copy preservation.
- **Multi-Provider Support**:
  - **Nextcloud** (WebDAV `PROPFIND`, `MKCOL`, streaming `GET`/`PUT`, `DELETE`, Secret Service keyring credentials)
  - **Google Drive** (Drive REST API v3 paginated listing, streaming download, resumable chunked upload, rate-limit backoff)
  - **NAS / SMB & Local** (mount verification via `/proc/mounts` so unmounted shares pause safely without deleting files)
  - **Dropbox** (selectable endpoint option with credential-gated stub)
- **Desktop & System Integration**: Native `egui` GUI with background scheduler, StatusNotifierItem (`ksni`) tray menu for KDE Plasma 6 / Linux, and `systemd` user service management.

## Building & Testing

```bash
cargo check --workspace
cargo test --workspace
cargo build --release --workspace
```

## Quick Start

```bash
# Interactive setup wizard
cargo run -p syncbear-cli -- wizard

# Inspect configuration and RAM budget
cargo run -p syncbear-cli -- status

# Run a configured sync pair (or --all)
cargo run -p syncbear-cli -- pair run --all

# Launch the desktop GUI
cargo run -p syncbear-gui
```
