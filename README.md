<div align="center">
  <a id="readme-top"></a>
  <img src="assets/syncbear-logo.png" alt="SyncBear" width="320" />
  <h1>SyncBear</h1>

  **Zero-bloat, strictly RAM-capped local-first file sync in Rust. No account lock-in, no AI, no telemetry.**

  [![Version: v1.0.0](https://img.shields.io/badge/Version-v1.0.0-success.svg)](https://github.com/Aureustaur/SyncBear/releases)
  [![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
  [![Platform: Linux | macOS | Windows](https://img.shields.io/badge/Platform-Linux_%7C_macOS_%7C_Windows-orange.svg)](#building--testing)
  [![Stack: Rust | egui | SQLite](https://img.shields.io/badge/Stack-Rust_%7C_egui_%7C_SQLite-red.svg)](#architecture)
  [![Local-First: No AI | No Telemetry](https://img.shields.io/badge/Local--First-No_AI_%7C_No_Telemetry-success.svg)](#why-syncbear)

  [**Releases**](https://github.com/Aureustaur/SyncBear/releases) · [**Report Bug**](https://github.com/Aureustaur/SyncBear/issues) · [**Request Feature**](https://github.com/Aureustaur/SyncBear/issues) · [**Security**](SECURITY.md)

  ---

  [Why SyncBear](#why-syncbear) · [Bear Built Ecosystem](#bear-built-ecosystem) · [Features](#features) · [Architecture](#architecture) · [Build](#building--testing) · [Quick Start](#quick-start) · [Security](#security-and-privacy) · [License](#license--acknowledgements)
</div>

---

SyncBear is a zero-bloat, strictly RAM-capped multi-provider and local/NAS sync engine with a headless CLI (`syncbear`), native Rust desktop GUI (`syncbear-gui` via `eframe`/`egui`), system theme matching, native file/folder pickers, selective sync, conflict resolution, Delete Guard with Trash support, and cross-platform builds for Linux, macOS, and Windows. It supersedes the archived Python `BearSync` client.

## Bear Built Ecosystem

SyncBear sits alongside the Bear Built suite of local-first creative and hardware desktop tools, each maintained as an independent repository:

| Application | Focus | Repository |
| :--- | :--- | :--- |
| **SyncBear** | Strictly RAM-capped multi-provider and local/NAS file sync engine, CLI, and native GUI | **This repository** |
| **[Kodiak](https://github.com/Aureustaur/Kodiak)** | Local-first AI task delegation workbench and autonomous desktop orchestrator | `Aureustaur/Kodiak` |
| **[BenchBear](https://github.com/Aureustaur/BenchBear)** | Hardware project wiki, parts inventory, BOMs, and driverless thermal barcode labels | `Aureustaur/BenchBear` |
| **[ImageBear](https://github.com/Aureustaur/ImageBear)** | Raster and vector image editing, text, layer styles, and animation (`editor-core`) | `Aureustaur/ImageBear` |
| **[InkBear](https://github.com/Aureustaur/InkBear)** | Layer-based painting and illustration studio built on `editor-core` | `Aureustaur/InkBear` |
| **[CutBear](https://github.com/Aureustaur/CutBear)** | Sign-vinyl cutting, nesting, preflight, and HP-GL / GP-GL / DMPL plotter output | `Aureustaur/CutBear` |
| **[SliceBear](https://github.com/Aureustaur/SliceBear)** | Deterministic Rust 3D slicer for TOML-described Klipper/Marlin printers | `Aureustaur/SliceBear` |

---

## Why SyncBear?

Cloud sync clients frequently consume hundreds of megabytes of RAM, pull in embedded browsers, or silently delete files when a network share unmounts. SyncBear keeps memory bounded, tracks state explicitly in SQLite WAL, and verifies mounts before touching files.

---

## Features

- **Strict Memory Ceiling (`RamBudget`)**: Bounded transfer concurrency, optional KB/s bandwidth throttling, and fixed-size chunked streaming via `BufferPool` so large files never load into RAM.
- **Three-Way State Tracking & Conflict Resolver**: SQLite WAL (`state.db`) baseline comparison supporting `Bidirectional`, `UploadOnly`, and `DownloadOnly` sync with conflict-copy preservation and an interactive **Conflicts** tab (*Keep Original*, *Keep Conflict Copy*, *Keep Both*).
- **Nextcloud-Style Selective Sync & Delete Guard**: Unified local-vs-server folder & file tree selector with safe local-only cleanup on deselection, configurable bulk deletion thresholds, and FreeDesktop.org / Google Drive **Trash** safety.
- **Multi-Provider Support**:
  - **Nextcloud & Generic WebDAV** (WebDAV `PROPFIND`, `MKCOL`, streaming `GET`/`PUT`, `DELETE`, Login Flow v2 browser sign-in, native OS keyring credentials)
  - **Google Drive** (Drive REST API v3 paginated listing, streaming download, resumable chunked upload, Drive Trash, rate-limit backoff, PKCE OAuth2 browser sign-in)
  - **Dropbox** (streaming Dropbox API v2 `list_folder`, chunked upload sessions, download, and `delete_v2` when authenticated)
  - **NAS / SMB & Local** (mount verification via `/proc/mounts` on Linux so unmounted shares pause safely without deleting files)
- **Real-Time & Headless Sync**: Debounced filesystem watcher (`notify`), configurable per-pair poll intervals, ignore pattern editor, dry-run preview modal (`--dry-run`), live per-pair progress bars, activity log, and headless `syncbear daemon` mode.
- **Live Sync Feedback & Accounts**: every pair card shows a progress bar with the percent, files, bytes and current file while it syncs, and the result of the last run when it is idle. **Settings › Accounts** lists each remote sign-in that your pairs use, shows whether the system keyring holds its secret, and lets you sign in again or forget it. A running pair shows the speed and the time left on its bar, and **Stop**, so a long transfer can be cancelled from its card.
- **Desktop & System Integration**: Native Linux (KDE Plasma / XDG Desktop Portal themes, Dolphin/XDG pickers, `ksni` StatusNotifierItem tray, D-Bus desktop notifications, `systemd --user` autostart), macOS, and Windows support.

---

## Architecture

SyncBear is organized as a three-crate Rust workspace:

- **`crates/syncbear-core`**: `RamBudget`, `BufferPool`, SQLite WAL three-way diff engine, mount guards, and provider backends.
- **`crates/syncbear-cli`**: Headless `syncbear` CLI, interactive setup wizard, dry-run planner, and background daemon.
- **`crates/syncbear-gui`**: Native `eframe`/`egui` desktop UI, KDE/XDG theme tracking, and `ksni` system tray integration.

---

## Building & Testing

```bash
cargo check --workspace
cargo test --workspace
cargo build --release --workspace
```

### Install from a Release Package (Linux)

Download the file from the [**Releases**](https://github.com/Aureustaur/SyncBear/releases) page. The file name holds the version, so it changes with each release. Check that the name starts with `syncbear`, then install the file by its full path. The commands below match the name of any version.

| Platform | Asset | Install |
| :--- | :--- | :--- |
| Debian, Ubuntu | `syncbear_<version>-1_amd64.deb` | `sudo apt install ./syncbear_*_amd64.deb` |
| Fedora, RHEL | `syncbear-<version>-1.x86_64.rpm` | `sudo dnf install ./syncbear-*.x86_64.rpm` |
| Arch, CachyOS | `syncbear-<version>-1-x86_64.pkg.tar.zst` | `sudo pacman -U ./syncbear-*-x86_64.pkg.tar.zst` |

Keep one version of each file in the download folder, because each command needs one match. Each asset has a `.sha256` file next to it. To check the download, run `sha256sum -c ./*.sha256` in the folder that holds the files. The packages install `/usr/bin/syncbear`, `/usr/bin/syncbear-gui`, the app launcher and the icon.

### File Manager Badges (Linux)

The release packages already contain the Dolphin plugin, the badge icons, and the Nemo, GNOME Files (Nautilus) and Caja extensions. Restart the file manager after the install. It reads these files only when it starts.

From a source build, install them by hand:

```bash
# Dolphin plugin and the badge icons (needs admin rights)
sudo ./scripts/install-dolphin-overlay.sh

# Nemo, GNOME Files and Caja emblems (no admin rights)
./scripts/install-filemanager-emblems.sh
```

The scripts show a note when they cannot find a file manager. Thunar cannot show these badges, because it has no emblem support for plugins.

### Local Install & Build Auto-Sync (Arch / CachyOS)

```bash
./scripts/install-local.sh --watch-builds
```

---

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

---

## Security and Privacy

SyncBear runs entirely on your machine with no telemetry, analytics, or vendor cloud backend. Credentials are stored via the system Secret Service keyring (`keyring`), and network traffic goes strictly to the endpoints you configure.

Report a suspected vulnerability privately through [GitHub Security Advisories](https://github.com/Aureustaur/SyncBear/security/advisories/new). See [SECURITY.md](SECURITY.md) for scope and triage expectations.

---

## License & Acknowledgements

Copyright © 2026 **Aureus K'Tharr**. Licensed under the **[Apache License, Version 2.0](LICENSE)**.

<div align="center">
  <br />
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/bear-built-logo-dark.png" />
    <source media="(prefers-color-scheme: light)" srcset="assets/bear-built-logo-light.png" />
    <img src="assets/bear-built-logo-dark.png" alt="Bear Built" width="180" />
  </picture>
  <p><strong>Created and Engineered by Aureus K'Tharr</strong></p>
  <p><a href="#readme-top">↑ Back to top</a></p>
</div>
