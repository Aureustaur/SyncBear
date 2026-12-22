# Changelog

All notable changes to **SyncBear** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.2.11] - 2026-12-22

### Fixed

- **Durable deletion approvals:** approved deletions now persist in SQLite until the run completes cleanly, execute before uploads/downloads, prune completed items from the blocked list on partial errors, and resume automatically on retry instead of losing approvals and re-triggering Delete Guard.
- **Runner scheduling & live progress:** the background poller skips pairs paused on Delete Guard, stamps poll timers when runs finish, queues new approvals if a sync is already running, and shows live scan/transfer counts on the Deletions tab.
- **Nextcloud/WebDAV reliability & concurrency:** cached the DAV client per sync run to reuse HTTP connections, folder-creation cache, and credentials; added capped exponential retry/backoff for transient WebDAV errors (`423`, `429`, `5xx`), a 120s HTTP read timeout, a bounded in-flight operation window in the engine, and atomic local Trash `.trashinfo` creation.
- **Desktop notification deduplication:** deduplicated repeated desktop alerts per pair/kind, escaped XDG notification markup, and updated the active notification in place instead of stacking duplicates.

## [1.2.10] - 2026-12-19

### Fixed

- **Deletion approval crash:** the Deletions tab now renders only visible rows with a virtualized list, so approving a large blocked list does not exhaust GPU memory and crash the window. Selection cleanup and counts no longer scan the full list for every selected path.
- **Mass deletion load:** sync operations now use a bounded concurrency limit, so approving thousands of remote deletions does not start thousands of HTTP requests at once.
- **Blocked reason placement:** the blocked deletion reason now appears in the fixed approval bar.

## [1.2.9] - 2026-12-19

### Fixed

- **Header overlap:** split the header into two rows. The logo and status badge sit on the first row with **Sync All**, **Pause**, and **Quit** on the right. The tabs sit on the second row and wrap on narrow windows, so long labels such as **Deletions (5383)** no longer overlap the action buttons.

## [1.2.8] - 2026-12-19

### Fixed

- **Deletion approval action:** moved the approval controls to a fixed bar above the Deletions list, so the selected count, **Select all**, and **Approve and delete** button stay visible with thousands of blocked paths. The button is now labeled **Approve and delete** to make the action clear.

## [1.2.7] - 2026-12-19

### Added

- **Approve blocked deletions:** the **Deletions** tab now has a checkbox for each blocked path, a **Select all** checkbox for each pair, and a nested folder tree with a checkbox at every folder level. A folder checkbox selects all files below that folder, while a nested subfolder checkbox selects only that subfolder. **Approve selected** runs the next sync with only the ticked paths approved; unselected deletions stay blocked and remain in the list. Approved deletions go to Trash under the block-all policy, and delete permanently only when that policy is selected.

## [1.2.6] - 2026-12-19

### Fixed

- **Leftover update backup files:** SyncBear now removes leftover updater backup and staging files beside its binaries when the app starts. On Windows, the old running app can stay locked until it exits, so its `.syncbear-gui.old-<pid>` file can remain after an update. Cleanup removes only SyncBear updater file names and leaves other files alone.

## [1.2.5] - 2026-12-18

### Added

- **Automatic update option:** **Settings → Updates** has a new **Automatic updates (download and install when I ask)** checkbox, off by default. When it is on and a newer release is found, a **Download & Install Update** button downloads the matching release archive, checks its SHA-256 checksum, and installs both `syncbear` and `syncbear-gui` beside the current copy. Restart SyncBear to use the new version. This works on Linux x86_64, macOS Intel and ARM, and Windows x86_64. A package-managed folder shows a clear error instead of changing files without permission.
- **Saved blocked deletions:** the **Deletions** tab now keeps its blocked deletion lists in the state database across app restarts. Saved pairs return as paused with their warning until a later completed sync clears the list or replaces it with a new one. The list also stays while a sync runs, and if that sync fails or is stopped.

## [1.2.4] - 2026-12-18

### Added

- **Planned deletions tab:** when Delete Guard pauses a run at the mass-deletion limit or blocks deletions, the sync report now keeps the blocked paths. A new **Deletions** tab lists each pair, the warning, and every path under **Delete from source** or **Delete from target**, with the endpoint shown for each side. The tab label shows the blocked count, and the dry-run preview also lists blocked deletion paths when it pauses.

## [1.2.3] - 2026-12-16

### Added

- **Service-specific "Do not sync" defaults:** the pair wizard now prefills the ignore list for the selected service. Nextcloud and WebDAV start with rejected names (`.htaccess`, `*.filepart`, `*.part`) plus system and temp files. Dropbox starts with its rejected system and Office temp files. The list stays editable, changes with the provider while it is still untouched, and has a **Service defaults** button. `matches_ignore` now supports filename prefix patterns such as `~$*` and `.~*`.

### Fixed

- **Tray Quit while hidden:** tray, single-instance and close handling moved from `App::ui` to `App::logic`, because eframe 0.38 calls only `logic` while the window is hidden. **Quit** now exits while hidden in the tray, and close-to-tray and show-from-second-launch work while hidden.

## [1.2.2] - 2026-12-13

### Fixed

- **Unbounded SQLite cache and WAL growth:** `open_state_db` now caps the SQLite page cache at 16 MB (`cache_size = -16000`), caps the WAL file at 32 MB (`journal_size_limit = 33554432`), and enables automatic checkpointing (`wal_autocheckpoint = 1000`). On large trees, an uncapped WAL and page cache pushed memory past the 2 GB soft limit and stalled the process in kernel reclaim.
- **High UI-thread CPU during syncs:** `prog_task` in `runner.rs` now throttles `ctx.request_repaint()` calls to 200 ms (5 Hz) instead of repainting on every finished file event.
- **Continuous 60+ FPS redraws on active progress bars:** disabled `egui::ProgressBar::animate` in `main.rs`, which forced constant frame redraws even when the window was minimized to the tray.

## [1.2.0] - 2026-12-13

### Added

- **A memory cap you can set:** Settings has a card with three sliders, for the soft limit, the hard limit and the swap limit. It shows the recommended values and the reason for them, the live value the kernel reports, and an **Apply cap** button. The saved values come back at every start, so the sliders and the real cap cannot disagree. The cap is applied through `systemctl --user set-property` when the app runs as a service, and through the app's own cgroup when it is started another way, so the button works in both cases. The install script sets 2 GB soft, 3 GB hard and 1 GB swap.
- **Resolve all conflicts at once:** the Conflicts tab has a **Resolve all** card with six rules: keep all originals, keep all conflict copies, keep all newest, keep all largest, keep all smallest, or keep both. Each rule asks for a second click, shows what it will do, and shows a progress bar while a long batch runs. A batch that fails on some files is logged as an error, with the failed count and the file names.

### Changed

- **A scan holds less of the tree:** the local file map is filled in place, the path keys are borrowed instead of copied, and no absolute path is kept per file. The server folders are read 8 at a time and saved, so the next scan reads only the folders that changed. On a test tree of 780,000 files the older build peaked at 1.7 GB in a scan.
- **Fewer conflict copies:**
  - A conflict copy is never synced, whether SyncBear made it or the Nextcloud client made it. A copy on a real tree was uploaded and then clashed with its own copy, which made a copy of a copy.
  - No conflict copy is made when the two files hold the same bytes. The app reads both sides and stops at the first different byte, so a file with the same content and a different change time is left alone and its state is recorded.
  - Each finished file saves its state at once, in batches of 200 inside one transaction. A restart, a stop or an out-of-memory kill in the middle of a run no longer makes the finished files look new, which was the main source of new conflicts.
- **The preview reads no file content:** a preview lists the conflict candidates with the same size on both sides under **Same size**, because only those can turn out to be equal. The sync itself reads them and makes no copy when the bytes match.
- **One save path:** the states of transfers and of the files that are already in sync are written by one writer, and each batch is one database transaction instead of a commit per file.

### Fixed

- **A partly failed batch was logged as a success:** the error list was emptied before the level was chosen, so a batch with failed files showed the success level. The failure count is now taken first.
- **Conflict copies were synced as normal files:** a copy had no record and was uploaded, and the next clash made a copy of a copy.

## [1.1.0] - 2026-12-10

### Added

- **Optional update check:** Settings has a new **Updates** card. When it is on, the app asks the GitHub releases page once at launch for the newest release. It shows the version of this build, says whether a newer one is available, and has **Open release page** and **Check now** buttons. Turn the box off and the app sends nothing. A build from a plain `cargo build` has no version tag, so it shows the newest release without a compare. The release workflow now bakes the tag into the build.
- **Badges in the Linux packages:** the `.deb`, `.rpm` and Arch packages now ship the Dolphin plugin, the badge icons and the Nemo, GNOME Files and Caja extensions, so a normal install shows the badges without any script. The plugin goes to the folder Qt reads on each format, and a small post-install step refreshes the icon cache. The release workflow builds the plugin in a Debian container, because the CI image has no KDE Frameworks 6 packages.
- **Status icons in Nemo, GNOME Files and Caja:** the same badges now work in three more file managers. Run `scripts/install-filemanager-emblems.sh`; it writes only to your home folder and needs no admin rights. It copies an extension only for the file managers you have. Thunar has no emblem support for plugins, so it is not covered.
- **Status icons in Dolphin:** a small KDE plugin now draws a badge on each file and folder in Dolphin. A green check means synced, a blue clock means waiting, blue arrows mean moving now, an orange mark means a conflict, a red cross means the pair failed, and a grey minus means an ignored file. Dolphin asks the app in the background, so the window never waits. Install it with `sudo scripts/install-dolphin-overlay.sh`. The script needs admin rights, because Dolphin reads overlay plugins only from Qt's plugin folder. It checks at the end that Dolphin will find the new copy.
- **File status for desktop badges (first step):** the app now answers a question about any file or folder in a pair: synced, pending, syncing, conflict, ignored or unknown. The answer comes on a private loopback port with a random token, so only your user can ask it. `syncbear state <path>` prints the answer, and the file-manager plugins that draw the little status icons use the same service.
- **Linux packages in the release:** the release workflow now builds a `.deb`, an `.rpm` and an Arch `.pkg.tar.zst` with nFPM, and attaches each one plus a checksum to the release, so Linux users can install without building.
- **Sync feedback per pair:** every pair card now shows a progress bar and a line of text. While a pair syncs, it shows the percent, files done, bytes done and the current file. When it is done, it shows the full bar, the file count, the size and the time of the last run.
- **Speed and time left:** while a pair syncs, its bar shows the speed and the time left, for example `38% — 768.0 KB of 2.0 MB • 128.0 KB/s • 10 s left — big.bin`. The byte count now grows during a large file, not only when the file finishes. When the bytes stop for a moment, the time left goes away at once and the speed fades to zero over the next few seconds, so the bar does not promise a finish that is not coming.
- **Stop a running pair:** while a pair syncs, its card shows **Stop**. Each pair now runs in its own task, so the app can stop a long transfer instead of waiting for it to finish. The card and the activity log report the stop.
- **Syncs start at launch:** when the app opens, the pairs you picked start a sync about 2 seconds later, so the window draws first and startup work does not compete with the sync. This is well before the first timer tick. A new **Syncs at app launch** choice in Settings sets this to every enabled pair or only the pairs marked **Start at launch**. That mark is a setting saved on each pair, so the pair and its setting stay together. During the short startup pause the pair card shows **Starting** and the footer says how many pairs will start, so the wait is not silent.
- **Accounts in Settings:** a new card lists the remote sign-ins that the pairs use, shows whether the system keyring holds the secret for each one, and offers **Sign in** (Nextcloud and Google Drive) and **Forget stored secret**.

### Changed

- **Install steps follow the release:** the README install commands match any file version (`syncbear_*_amd64.deb`), and the release workflow writes each release's download table from the names it built, so no file name rots after a version bump.

### Fixed

- **The header logo has no dark box:** the logo art now has a transparent background, so the bear and the SyncBear wordmark sit on the header colour instead of on a dark rectangle.
- **The app-launch sync no longer waits on startup work:** the runner now builds the file watcher and the conflict scan in the background. On a big folder those steps took many seconds, so the card sat on **Starting** long after the app opened, before any sync began.
- **A slow scan no longer looks frozen:** while a pair scans and there is no file progress yet, the bar counts the seconds and shows what the scan has looked at so far, for example `Scanning for changes… 7 s • 1234 files • 5.0 MB`. The footer also names the pair that just started, so the app-launch text does not stay on screen for the whole run.
- **The pair wizard no longer freezes on a locked keyring:** the wizard now sends the secret to a worker thread, the same way the Accounts card does it. A locked or slow keyring waits there, not on the window, and the footer reports the result.

### Removed

- **`packaging/PKGBUILD`:** the nFPM file (`packaging/nfpm.yaml`) is now the only definition of the Arch package, so the release package and a source build cannot list different files or dependencies.

## [1.0.0] - 2026-12-09

### Added

- **Tray state icons:** the tray icon and title follow the sync state (idle, syncing, error) using `assets/sync.png` and `assets/Error.png`, and the header shows the same badge while syncing or after an error.
- **Single-instance guard:** a second launch asks the open window to come to the front and exits, on a per-user Unix socket that is removed on a normal quit.
- **Explicit XWayland opt-in:** new `use_xwayland_for_tray` setting (off by default, only with close-to-tray) so Close can hide on Wayland. Settings shows the running window backend.

### Fixed

- **Tray icon did not change:** Plasma prefers `IconName` over `IconPixmap`, so the fixed name kept the plain icon. The name is sent only for idle; state pictures are used otherwise.
- **Close-to-tray was unreachable:** the Settings page now scrolls, the option is plainly labelled, and Close hides only when a tray and a backend that can hide are present.
- **Autostart opened a second window:** the login unit is enabled without starting it immediately.

### Changed

- The theme picker moved from the header into a new Appearance card on the Settings page.

## [0.1.1] - 2026-12-09

### Security & Stability

- **Path Traversal Prevention (`syncbear-core`):** Added `safe_join_rel` across `engine.rs` and `LocalFsDriver` plus strict `/` boundary checks (and `..`/`\` rejection) in Nextcloud/WebDAV `href_to_rel_path`.
- **OAuth & Unicode Protocol Hardening:** Automatically clears and refreshes expired Google Drive OAuth2 tokens on `401 Unauthorized`; escapes non-ASCII code points (`\uXXXX`) in Dropbox `Dropbox-API-Arg` headers and fixes Unicode-safe prefix stripping without raw byte-slice panics.
- **Engine Reliability:** Added atomic sequence counters to `syncbear-stage-*` staging files for concurrent cloud-to-cloud transfers, and persisted completed SQLite baselines before surfacing partial-batch transfer errors.
- **Correct Ignore Matching & Safe Config Recovery:** Fixed plain `matches_ignore` patterns to match whole `/` segments instead of arbitrary substrings, and backed up unparseable `config.json` files (`<path>.corrupt-<ts>`) with warnings instead of silently overwriting defaults.
- **Watcher Echo Cooldown:** Added a 4-second post-sync cooldown in both `syncbear-gui` and `syncbear` daemon mode to suppress redundant `notify` watcher re-runs triggered by SyncBear's own writes.
- **Cleanup & Cross-Platform Packaging:** Removed the duplicate legacy sync engine in `syncbear-core` (migrating its tests to the unified engine), quoted `ExecStart` in generated systemd user units, gated systemd autostart controls cleanly to Linux builds, and upgraded CI/Release workflows to `actions/checkout@v7` and `actions/cache@v6`.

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
