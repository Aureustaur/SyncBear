use crate::{expand_tilde, matches_ignore, Endpoint, SyncPair};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{debug, warn};

#[derive(Debug, Clone)]
struct WatchedRoot {
    pair_id: String,
    root: PathBuf,
    ignores: Vec<String>,
}

pub struct PairWatcherHandle {
    _watcher: RecommendedWatcher,
    _task: tokio::task::JoinHandle<()>,
}

/// Check whether a filesystem event path under `root` should trigger a sync.
pub fn should_trigger_for_path(root: &Path, changed: &Path, ignores: &[String]) -> bool {
    let Ok(rel) = changed.strip_prefix(root) else {
        return false;
    };
    let rel_str = rel.to_string_lossy().replace('\\', "/");
    if rel_str.is_empty() {
        return false;
    }
    !matches_ignore(&rel_str, ignores)
}

fn collect_watched_roots(pairs: &[SyncPair]) -> Vec<WatchedRoot> {
    let mut roots = Vec::new();
    for pair in pairs {
        if !pair.enabled {
            continue;
        }
        let ignores = pair.effective_ignore_patterns();
        for ep in [&pair.source, &pair.target] {
            match ep {
                Endpoint::Local { path } => {
                    let expanded = expand_tilde(path);
                    if expanded.exists() {
                        roots.push(WatchedRoot {
                            pair_id: pair.id.clone(),
                            root: expanded,
                            ignores: ignores.clone(),
                        });
                    }
                }
                Endpoint::NasSmb { mount_path, .. } if ep.is_ready() => {
                    let expanded = expand_tilde(mount_path);
                    roots.push(WatchedRoot {
                        pair_id: pair.id.clone(),
                        root: expanded,
                        ignores: ignores.clone(),
                    });
                }
                _ => {}
            }
        }
    }
    roots
}

/// Start a debounced filesystem watcher for enabled local/NAS sync pairs.
pub fn start_pair_watcher(
    pairs: &[SyncPair],
    debounce: Duration,
    on_pair_dirty: mpsc::UnboundedSender<String>,
) -> Result<PairWatcherHandle, String> {
    let watched = Arc::new(collect_watched_roots(pairs));
    let (raw_tx, mut raw_rx) = mpsc::unbounded_channel::<String>();

    let watched_cb = Arc::clone(&watched);
    let mut watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
        let Ok(ev) = res else {
            return;
        };
        if matches!(ev.kind, EventKind::Access(_)) {
            return;
        }
        for path in &ev.paths {
            for item in watched_cb.iter() {
                if should_trigger_for_path(&item.root, path, &item.ignores) {
                    let _ = raw_tx.send(item.pair_id.clone());
                }
            }
        }
    })
    .map_err(|e| format!("failed to initialize fs watcher: {e}"))?;

    for item in watched.iter() {
        if let Err(err) = watcher.watch(&item.root, RecursiveMode::Recursive) {
            warn!(path = %item.root.display(), "Failed watching directory: {err}");
        } else {
            debug!(pair = %item.pair_id, path = %item.root.display(), "Watching directory for changes");
        }
    }

    let task = tokio::spawn(async move {
        let mut pending: HashMap<String, Instant> = HashMap::new();
        let mut tick = tokio::time::interval(Duration::from_millis(350));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                maybe_id = raw_rx.recv() => {
                    match maybe_id {
                        Some(pair_id) => {
                            pending.insert(pair_id, Instant::now() + debounce);
                        }
                        None => break,
                    }
                }
                _ = tick.tick() => {
                    if pending.is_empty() {
                        continue;
                    }
                    let now = Instant::now();
                    let ready: Vec<String> = pending
                        .iter()
                        .filter_map(|(id, due)| if now >= *due { Some(id.clone()) } else { None })
                        .collect();
                    for id in ready {
                        pending.remove(&id);
                        let _ = on_pair_dirty.send(id);
                    }
                }
            }
        }
    });

    Ok(PairWatcherHandle {
        _watcher: watcher,
        _task: task,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_should_trigger_ignores_temp_and_patterns() {
        let root = Path::new("/tmp/syncbear-watch");
        let ignores = vec!["*.tmp".into(), ".DS_Store".into()];
        assert!(should_trigger_for_path(
            root,
            Path::new("/tmp/syncbear-watch/docs/note.md"),
            &ignores
        ));
        assert!(!should_trigger_for_path(
            root,
            Path::new("/tmp/syncbear-watch/docs/.note.md.syncbear-tmp"),
            &ignores
        ));
        assert!(!should_trigger_for_path(
            root,
            Path::new("/tmp/syncbear-watch/scratch.tmp"),
            &ignores
        ));
        assert!(!should_trigger_for_path(
            root,
            Path::new("/tmp/other/note.md"),
            &ignores
        ));
    }
}
