use std::collections::{BTreeMap, HashMap};
use syncbear_core::{is_path_excluded, normalize_rel_path, DirChild};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ItemPresence {
    BothMatch,
    BothDiffers,
    ServerOnly,
    LocalOnly,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergedDirChild {
    pub name: String,
    pub is_dir: bool,
    pub local_size: Option<i64>,
    pub remote_size: Option<i64>,
    pub presence: ItemPresence,
}

pub fn merge_local_and_remote_children(
    local: &[DirChild],
    remote: &[DirChild],
) -> Vec<MergedDirChild> {
    type ChildPair<'a> = (Option<&'a DirChild>, Option<&'a DirChild>);
    let mut map: BTreeMap<(bool, String), ChildPair<'_>> = BTreeMap::new();
    for item in local {
        map.entry((!item.is_dir, item.name.clone())).or_default().0 = Some(item);
    }
    for item in remote {
        map.entry((!item.is_dir, item.name.clone())).or_default().1 = Some(item);
    }

    map.into_iter()
        .map(|((not_dir, name), (l_opt, r_opt))| {
            let is_dir = !not_dir;
            let (local_size, remote_size, presence) = match (l_opt, r_opt) {
                (Some(l), Some(r)) => {
                    let pres = if is_dir || l.size == r.size {
                        ItemPresence::BothMatch
                    } else {
                        ItemPresence::BothDiffers
                    };
                    (Some(l.size), Some(r.size), pres)
                }
                (None, Some(r)) => (None, Some(r.size), ItemPresence::ServerOnly),
                (Some(l), None) => (Some(l.size), None, ItemPresence::LocalOnly),
                (None, None) => unreachable!(),
            };
            MergedDirChild {
                name,
                is_dir,
                local_size,
                remote_size,
                presence,
            }
        })
        .collect()
}

pub fn is_node_checked(rel_path: &str, excluded: &[String]) -> bool {
    !is_path_excluded(rel_path, excluded)
}

pub fn has_excluded_descendant(rel_path: &str, excluded: &[String]) -> bool {
    let norm = normalize_rel_path(rel_path);
    if norm.is_empty() {
        return !excluded.is_empty();
    }
    let prefix = format!("{norm}/");
    excluded
        .iter()
        .any(|ex| normalize_rel_path(ex).starts_with(&prefix))
}

/// Toggle selection of `rel_path` in `excluded` (supporting Nextcloud-style ancestor splitting).
pub fn toggle_node_selection(
    rel_path: &str,
    checked: bool,
    excluded: &mut Vec<String>,
    tree_cache: &HashMap<String, Vec<MergedDirChild>>,
) {
    let target = normalize_rel_path(rel_path);
    if target.is_empty() {
        return;
    }

    if !checked {
        let prefix = format!("{target}/");
        excluded.retain(|ex| {
            let n = normalize_rel_path(ex);
            n != target && !n.starts_with(&prefix)
        });
        excluded.push(target);
        normalize_excluded_list(excluded);
        return;
    }

    // Checked = true: remove exact match and descendants first.
    let target_prefix = format!("{target}/");
    excluded.retain(|ex| {
        let n = normalize_rel_path(ex);
        n != target && !n.starts_with(&target_prefix)
    });

    // If an ancestor folder was excluded, split that ancestor down to `target` using loaded siblings
    // so only `target` (and its subtree) becomes checked while siblings remain excluded.
    let ancestor = excluded.iter().find_map(|ex| {
        let n = normalize_rel_path(ex);
        if !n.is_empty() && target.starts_with(&format!("{n}/")) {
            Some(n)
        } else {
            None
        }
    });

    if let Some(anc) = ancestor {
        excluded.retain(|ex| normalize_rel_path(ex) != anc);
        let rel_inside = target.strip_prefix(&format!("{anc}/")).unwrap_or("");
        let mut cur_dir = anc;
        for seg in rel_inside.split('/').filter(|s| !s.is_empty()) {
            if let Some(children) = tree_cache.get(&cur_dir) {
                for child in children {
                    if child.name != seg {
                        let sib = format!("{cur_dir}/{}", child.name);
                        excluded.push(sib);
                    }
                }
            }
            cur_dir = format!("{cur_dir}/{seg}");
        }
    }

    normalize_excluded_list(excluded);
}

fn normalize_excluded_list(excluded: &mut Vec<String>) {
    for item in excluded.iter_mut() {
        *item = normalize_rel_path(item);
    }
    excluded.retain(|s| !s.is_empty());
    excluded.sort();
    excluded.dedup();
}

pub fn format_bytes(bytes: i64) -> String {
    if bytes <= 0 {
        return "0 B".into();
    }
    let b = bytes as f64;
    if b < 1024.0 {
        format!("{bytes} B")
    } else if b < 1024.0 * 1024.0 {
        format!("{:.1} KB", b / 1024.0)
    } else if b < 1024.0 * 1024.0 * 1024.0 {
        format!("{:.1} MB", b / (1024.0 * 1024.0))
    } else {
        format!("{:.2} GB", b / (1024.0 * 1024.0 * 1024.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_merge_local_and_remote_children() {
        let local = vec![
            DirChild {
                name: "Docs".into(),
                is_dir: true,
                size: 0,
            },
            DirChild {
                name: "a.txt".into(),
                is_dir: false,
                size: 10,
            },
            DirChild {
                name: "local_only.txt".into(),
                is_dir: false,
                size: 5,
            },
        ];
        let remote = vec![
            DirChild {
                name: "Docs".into(),
                is_dir: true,
                size: 0,
            },
            DirChild {
                name: "a.txt".into(),
                is_dir: false,
                size: 20,
            },
            DirChild {
                name: "server_only.txt".into(),
                is_dir: false,
                size: 99,
            },
        ];

        let merged = merge_local_and_remote_children(&local, &remote);
        assert_eq!(merged.len(), 4);
        assert!(merged[0].is_dir && merged[0].name == "Docs");
        assert_eq!(merged[0].presence, ItemPresence::BothMatch);
        assert_eq!(merged[1].name, "a.txt");
        assert_eq!(merged[1].presence, ItemPresence::BothDiffers);
        assert_eq!(merged[2].name, "local_only.txt");
        assert_eq!(merged[2].presence, ItemPresence::LocalOnly);
        assert_eq!(merged[3].name, "server_only.txt");
        assert_eq!(merged[3].presence, ItemPresence::ServerOnly);
    }

    #[test]
    fn test_toggle_node_selection_and_ancestor_split() {
        let mut cache = HashMap::new();
        cache.insert(
            "Projects".into(),
            vec![
                MergedDirChild {
                    name: "SyncBear".into(),
                    is_dir: true,
                    local_size: Some(0),
                    remote_size: Some(0),
                    presence: ItemPresence::BothMatch,
                },
                MergedDirChild {
                    name: "Archive".into(),
                    is_dir: true,
                    local_size: None,
                    remote_size: Some(0),
                    presence: ItemPresence::ServerOnly,
                },
            ],
        );
        cache.insert(
            "Projects/SyncBear".into(),
            vec![
                MergedDirChild {
                    name: "src".into(),
                    is_dir: true,
                    local_size: Some(0),
                    remote_size: Some(0),
                    presence: ItemPresence::BothMatch,
                },
                MergedDirChild {
                    name: "target".into(),
                    is_dir: true,
                    local_size: None,
                    remote_size: Some(0),
                    presence: ItemPresence::ServerOnly,
                },
            ],
        );

        let mut excluded = Vec::new();
        toggle_node_selection("Projects", false, &mut excluded, &cache);
        assert_eq!(excluded, vec!["Projects"]);
        assert!(!is_node_checked("Projects/SyncBear/src", &excluded));

        toggle_node_selection("Projects/SyncBear/src", true, &mut excluded, &cache);
        assert_eq!(
            excluded,
            vec!["Projects/Archive", "Projects/SyncBear/target"]
        );
        assert!(is_node_checked("Projects/SyncBear/src", &excluded));
        assert!(has_excluded_descendant("Projects", &excluded));
        assert!(!is_node_checked("Projects/Archive", &excluded));
        assert!(!is_node_checked("Projects/SyncBear/target", &excluded));
    }
}
