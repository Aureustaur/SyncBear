<div align="center">
  <a id="readme-top"></a>
  <h1>SyncBear</h1>

  **Zero-bloat, strictly RAM-capped local-first file sync in Rust. No account lock-in, no AI, no telemetry.**

  [![Version: v0.1.0](https://img.shields.io/badge/Version-v0.1.0-success.svg)](https://github.com/Aureustaur/SyncBear/releases)
  [![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
  [![Platform: Linux](https://img.shields.io/badge/Platform-Linux-orange.svg)](#building--testing)
  [![Stack: Rust | egui | SQLite](https://img.shields.io/badge/Stack-Rust_%7C_egui_%7C_SQLite-red.svg)](#architecture)
  [![Local-First: No AI | No Telemetry](https://img.shields.io/badge/Local--First-No_AI_%7C_No_Telemetry-success.svg)](#why-syncbear)

  [**Releases**](https://github.com/Aureustaur/SyncBear/releases) · [**Report Bug**](https://github.com/Aureustaur/SyncBear/issues) · [**Request Feature**](https://github.com/Aureustaur/SyncBear/issues) · [**Security**](SECURITY.md)

  ---

  [Why SyncBear](#why-syncbear) · [Bear Built Ecosystem](#bear-built-ecosystem) · [Features](#features) · [Architecture](#architecture) · [Build](#building--testing) · [Quick Start](#quick-start) · [Security](#security-and-privacy) · [License](#license--acknowledgements)
</div>

---

SyncBear is a zero-bloat, strictly RAM-capped multi-provider and local/NAS sync engine with a CLI (`syncbear`), native Rust desktop GUI (`syncbear-gui` via `eframe`/`egui`), KDE Plasma 6 system theme integration, native XDG folder pickers, system tray integration, and `systemd` user autostart. It supersedes the archived Python `BearSync` client.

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

- **Strict Memory Ceiling (`RamBudget`)**: Bounded transfer concurrency and fixed-size chunked streaming via `BufferPool` so large files never load into RAM.
- **Three-Way State Tracking**: SQLite WAL (`state.db`) baseline comparison supporting `Bidirectional`, `UploadOnly`, and `DownloadOnly` sync with conflict-copy preservation.
- **Multi-Provider Support**:
  - **Nextcloud** (WebDAV `PROPFIND`, `MKCOL`, streaming `GET`/`PUT`, `DELETE`, Login Flow v2 browser sign-in, Secret Service `keyring` credentials)
  - **Google Drive** (Drive REST API v3 paginated listing, streaming download, resumable chunked upload, rate-limit backoff, PKCE OAuth2 browser sign-in)
  - **NAS / SMB & Local** (mount verification via `/proc/mounts` so unmounted shares pause safely without deleting files)
  - **Dropbox** (selectable endpoint option with credential-gated stub)
- **Real-Time & Headless Sync**: Debounced filesystem watcher (`notify`), live per-pair progress bars, activity log, dry-run preview (`--dry-run`), and headless `syncbear daemon` mode.
- **Desktop & System Integration**: Follows KDE Plasma / XDG Desktop Portal light/dark schemes and accent colors (`System / Light / Dark`), native Dolphin/XDG folder & remote folder browsers, StatusNotifierItem (`ksni`) tray menu, and `systemd` user service management.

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
