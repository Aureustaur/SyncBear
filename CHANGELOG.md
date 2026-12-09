# Changelog

All notable changes to **SyncBear** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Core strictly RAM-capped sync engine (`syncbear-core`) with SQLite WAL three-way state tracking (`Bidirectional`, `UploadOnly`, `DownloadOnly`) and conflict-copy preservation.
- Multi-provider backends for Nextcloud (WebDAV + Login Flow v2 + Secret Service keyring), Google Drive (Drive REST API v3 + PKCE OAuth2), and NAS/SMB or local mounts with `/proc/mounts` safety verification.
- Headless CLI (`syncbear`) with interactive wizard, dry-run preview, and background daemon mode (`notify` watcher + periodic scheduler).
- Native desktop GUI (`syncbear-gui` via `eframe`/`egui`) with KDE Plasma / XDG Desktop Portal theme integration, StatusNotifierItem (`ksni`) tray menu, and `systemd` user autostart.
- Added `LICENSE` (Apache-2.0), `SECURITY.md`, and standardized Bear Built README layout.
