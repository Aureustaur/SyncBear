# Changelog

All notable changes to **SyncBear** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-09

### Added

- **Strictly RAM-Capped Sync Engine (`syncbear-core`):** Permit-bounded `RamBudget` & `BufferPool` streaming (with optional KB/s bandwidth throttling), SQLite WAL three-way state tracking (`Bidirectional`, `UploadOnly`, `DownloadOnly`), atomic `.syncbear-tmp` writes, and conflict-copy preservation.
- **Multi-Provider Storage Backends:**
  - **Nextcloud WebDAV:** Full streaming WebDAV + one-click Login Flow v2 browser sign-in (`Secret Service` keyring).
  - **Generic WebDAV:** Configurable WebDAV endpoint supporting optional HTTP Basic authentication.
  - **Google Drive:** Drive REST API v3 with paginated listing, resumable chunked uploads, PKCE loopback OAuth2, automatic token refresh, and Drive Trash deletion.
  - **Dropbox:** Streaming Dropbox API v2 (`list_folder`, chunked upload sessions, download, and `delete_v2`) when authenticated, with a clean unconfigured fallback option.
  - **NAS / SMB & Local:** Native filesystem sync with `/proc/mounts` mount-verification safety to avoid false deletions on unmounted shares.
- **Safety Guards & Conflict Resolution:**
  - **Delete Guard & Trash:** Configurable deletion policies (`MoveToTrash` via FreeDesktop.org `$XDG_DATA_HOME/Trash`, `ProtectNoDelete`, `PermanentDelete`) plus configurable bulk-deletion pause threshold.
  - **Nextcloud-Style Selective Sync:** Unified local-vs-server folder & file tree selector with presence badges and safe local-only cleanup when deselecting synced paths.
  - **Conflict Resolver & Notifications:** GUI **Conflicts** tab (`Keep Original`, `Keep Conflict Copy`, `Keep Both`) and native XDG / KDE desktop notifications via D-Bus.
- **Desktop GUI (`syncbear-gui`) & CLI (`syncbear`):**
  - Native `eframe`/`egui` UI following KDE Plasma 6 / XDG Desktop Portal themes (`System`, `Light`, `Dark`), `ksni` StatusNotifierItem tray integration, native XDG folder pickers, remote folder browser, live transfer progress, activity log, per-pair poll intervals, ignore editor, and dry-run preview modal.
  - Headless CLI with `wizard`, `status`, `pair list|run (--dry-run)|test`, `autostart`, and `daemon` mode.
  - GitHub Actions CI workflow (`.github/workflows/ci.yml`), `packaging/PKGBUILD`, `LICENSE` (Apache-2.0), and `SECURITY.md`.
