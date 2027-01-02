//! File-based service discovery (`file_sd_configs`) supporting JSON & YAML target files,
//! glob patterns (`*`, `?`, `**`), mtime/xxh3 change detection, and strict `<= 16 MiB` reads.

use crate::config::FileSdConfig;
use crate::sd::{MAX_SD_BODY_BYTES, RawTargetGroup, TargetGroup};
use anyhow::{Context, Result, ensure};
use hashbrown::HashMap;
use std::fs::{self, File};
use std::io::Read as _;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use xxhash_rust::xxh3::xxh3_64;

const MAX_GLOB_FILES: usize = 4096;
const MAX_GLOB_DEPTH: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileFingerprint {
    mtime_nanos: u128,
    len: u64,
    ino: u64,
    content_hash: u64,
}

#[inline]
fn file_inode(meta: &fs::Metadata) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        meta.ino()
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        0
    }
}

/// Stateful change-detecting tracker for a single [`FileSdConfig`].
#[derive(Debug, Default)]
pub struct FileSdWatcher {
    fingerprints: HashMap<PathBuf, FileFingerprint>,
    cached_groups: HashMap<PathBuf, Vec<TargetGroup>>,
}

impl FileSdWatcher {
    pub fn new() -> Self {
        Self::default()
    }

    /// Scan all configured glob patterns, re-parsing only modified/added files.
    ///
    /// Returns `Ok(Some(groups))` if the discovered target set changed since the previous poll
    /// (or on the first poll), and `Ok(None)` if nothing changed.
    pub fn poll(&mut self, cfg: &FileSdConfig) -> Result<Option<Vec<TargetGroup>>> {
        let mut matched_paths: Vec<PathBuf> = Vec::new();
        for pattern in &cfg.files {
            let paths = expand_glob(pattern)?;
            for p in paths {
                if !matched_paths.contains(&p) {
                    matched_paths.push(p);
                    ensure!(
                        matched_paths.len() <= MAX_GLOB_FILES,
                        "file_sd matched more than {MAX_GLOB_FILES} files"
                    );
                }
            }
        }
        matched_paths.sort();

        let mut changed = false;

        // Detect deleted files.
        let current_set: hashbrown::HashSet<&PathBuf> = matched_paths.iter().collect();
        let removed: Vec<PathBuf> = self
            .fingerprints
            .keys()
            .filter(|k| !current_set.contains(k))
            .cloned()
            .collect();
        if !removed.is_empty() {
            changed = true;
            for p in removed {
                self.fingerprints.remove(&p);
                self.cached_groups.remove(&p);
            }
        }

        // Check each matched file by (mtime, len, ino) fast-skip when >1s old, else verify content hash.
        let now = SystemTime::now();
        for path in &matched_paths {
            let meta = match fs::metadata(path) {
                Ok(m) if m.is_file() => m,
                _ => continue,
            };
            let modified = meta.modified().ok();
            let mtime_nanos = modified
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map_or(0, |d| d.as_nanos());
            let len = meta.len();
            let ino = file_inode(&meta);
            ensure!(
                len <= MAX_SD_BODY_BYTES as u64,
                "file_sd file {} exceeds {} bytes",
                path.display(),
                MAX_SD_BODY_BYTES
            );

            // Skip disk read & hash when (mtime, len, ino) are unchanged and file mtime is > 1s old.
            // Within the 1s granularity window, fall through to hash check so rapid edits never miss!
            if let Some(prev) = self.fingerprints.get(path)
                && prev.mtime_nanos == mtime_nanos
                && prev.len == len
                && prev.ino == ino
                && modified
                    .and_then(|t| now.duration_since(t).ok())
                    .is_some_and(|age| age > Duration::from_secs(1))
            {
                continue;
            }

            let raw = read_bounded_file(path)?;
            let content_hash = xxh3_64(&raw);
            let fp = FileFingerprint {
                mtime_nanos,
                len,
                ino,
                content_hash,
            };
            if self.fingerprints.get(path) == Some(&fp) {
                continue;
            }
            let groups = parse_target_file(path, &raw)?;
            self.fingerprints.insert(path.clone(), fp);
            self.cached_groups.insert(path.clone(), groups);
            changed = true;
        }

        if !changed && !self.fingerprints.is_empty() {
            return Ok(None);
        }

        let mut all = Vec::new();
        for path in &matched_paths {
            if let Some(gs) = self.cached_groups.get(path) {
                all.extend(gs.iter().cloned());
            }
        }
        Ok(Some(all))
    }
}

/// One-shot helper loading all target groups from a [`FileSdConfig`].
pub fn discover_file_once(cfg: &FileSdConfig) -> Result<Vec<TargetGroup>> {
    let mut watcher = FileSdWatcher::new();
    Ok(watcher.poll(cfg)?.unwrap_or_default())
}

fn read_bounded_file(path: &Path) -> Result<Vec<u8>> {
    let file =
        File::open(path).with_context(|| format!("failed to open file_sd {}", path.display()))?;
    let meta = file
        .metadata()
        .with_context(|| format!("failed to stat file_sd {}", path.display()))?;
    ensure!(
        meta.len() <= MAX_SD_BODY_BYTES as u64,
        "file_sd {} exceeds {} bytes",
        path.display(),
        MAX_SD_BODY_BYTES
    );
    let mut buf = Vec::with_capacity((meta.len() as usize).min(MAX_SD_BODY_BYTES));
    file.take((MAX_SD_BODY_BYTES + 1) as u64)
        .read_to_end(&mut buf)
        .with_context(|| format!("failed reading file_sd {}", path.display()))?;
    ensure!(
        buf.len() <= MAX_SD_BODY_BYTES,
        "file_sd {} exceeds {} bytes",
        path.display(),
        MAX_SD_BODY_BYTES
    );
    Ok(buf)
}

fn parse_target_file(path: &Path, raw: &[u8]) -> Result<Vec<TargetGroup>> {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();

    let raw_groups: Vec<RawTargetGroup> = if ext == "json" {
        serde_json::from_slice(raw)
            .with_context(|| format!("invalid JSON in file_sd {}", path.display()))?
    } else if ext == "yaml" || ext == "yml" {
        serde_yaml_ng::from_slice(raw)
            .with_context(|| format!("invalid YAML in file_sd {}", path.display()))?
    } else {
        serde_json::from_slice(raw)
            .or_else(|_| serde_yaml_ng::from_slice(raw))
            .with_context(|| format!("invalid JSON/YAML in file_sd {}", path.display()))?
    };

    let filepath_str = path.to_string_lossy().into_owned();
    let mut out = Vec::with_capacity(raw_groups.len());
    for (idx, rg) in raw_groups.into_iter().enumerate() {
        let mut labels = rg.labels;
        labels
            .entry("__meta_filepath".to_owned())
            .or_insert_with(|| filepath_str.clone());
        out.push(TargetGroup {
            source: format!("file:{filepath_str}:{idx}"),
            targets: rg.targets,
            labels,
        });
    }
    Ok(out)
}

fn has_glob_meta(s: &str) -> bool {
    s.bytes().any(|b| matches!(b, b'*' | b'?' | b'['))
}

/// Pure-Rust bounded glob expander supporting `*`, `?`, `[abc]`, and `**`.
pub fn expand_glob(pattern: &str) -> Result<Vec<PathBuf>> {
    if !has_glob_meta(pattern) {
        let p = PathBuf::from(pattern);
        return if p.is_file() {
            Ok(vec![p])
        } else {
            Ok(Vec::new())
        };
    }

    let path = Path::new(pattern);
    let mut base = PathBuf::new();
    let mut rest_segments: Vec<String> = Vec::new();
    let mut saw_glob = false;

    for comp in path.components() {
        match comp {
            Component::Prefix(p) if !saw_glob => base.push(p.as_os_str()),
            Component::RootDir if !saw_glob => base.push(Component::RootDir.as_os_str()),
            Component::CurDir if !saw_glob => base.push("."),
            Component::ParentDir if !saw_glob => base.push(".."),
            Component::Normal(os) => {
                let s = os.to_string_lossy();
                if !saw_glob && !has_glob_meta(&s) {
                    base.push(os);
                } else {
                    saw_glob = true;
                    rest_segments.push(s.into_owned());
                }
            }
            _ => {
                saw_glob = true;
                rest_segments.push(comp.as_os_str().to_string_lossy().into_owned());
            }
        }
    }

    if base.as_os_str().is_empty() {
        base.push(".");
    }
    let mut out = Vec::new();
    walk_glob(&base, &rest_segments, 0, &mut out)?;
    out.sort();
    Ok(out)
}

fn walk_glob(dir: &Path, segs: &[String], depth: usize, out: &mut Vec<PathBuf>) -> Result<()> {
    if depth > MAX_GLOB_DEPTH || out.len() >= MAX_GLOB_FILES {
        return Ok(());
    }
    let Some((head, tail)) = segs.split_first() else {
        if dir.is_file() {
            out.push(dir.to_path_buf());
        }
        return Ok(());
    };

    if head == "**" {
        // Zero directories match
        walk_glob(dir, tail, depth + 1, out)?;
        // One or more directories match
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                if out.len() >= MAX_GLOB_FILES {
                    break;
                }
                let p = entry.path();
                if entry.file_type().is_ok_and(|ft| ft.is_dir()) {
                    walk_glob(&p, segs, depth + 1, out)?;
                }
            }
        }
        return Ok(());
    }

    let Ok(entries) = fs::read_dir(dir) else {
        return Ok(());
    };
    for entry in entries.flatten() {
        if out.len() >= MAX_GLOB_FILES {
            break;
        }
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if !glob_segment_match(head, &name_str) {
            continue;
        }
        let p = entry.path();
        if tail.is_empty() {
            if p.is_file() {
                out.push(p);
            }
        } else if p.is_dir() {
            walk_glob(&p, tail, depth + 1, out)?;
        }
    }
    Ok(())
}

/// Match a single path segment against a glob pattern (`*`, `?`, `[a-z]`).
fn glob_segment_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_pi, mut star_ti) = (None::<usize>, 0usize);

    while ti < t.len() {
        if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if pi < p.len() && p[pi] == '?' {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '[' {
            if let Some((matched, next_pi)) = match_char_class(&p, pi, t[ti])
                && matched
            {
                pi = next_pi;
                ti += 1;
                continue;
            }
            if let Some(sp) = star_pi {
                pi = sp + 1;
                star_ti += 1;
                ti = star_ti;
            } else {
                return false;
            }
        } else if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

fn match_char_class(p: &[char], start: usize, ch: char) -> Option<(bool, usize)> {
    let mut i = start + 1;
    if i >= p.len() {
        return None;
    }
    let negate = p[i] == '!' || p[i] == '^';
    if negate {
        i += 1;
    }
    let mut found = false;
    while i < p.len() && p[i] != ']' {
        if i + 2 < p.len() && p[i + 1] == '-' && p[i + 2] != ']' {
            if ch >= p[i] && ch <= p[i + 2] {
                found = true;
            }
            i += 3;
        } else {
            if ch == p[i] {
                found = true;
            }
            i += 1;
        }
    }
    if i < p.len() && p[i] == ']' {
        Some((if negate { !found } else { found }, i + 1))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tempfile::tempdir;

    #[test]
    fn file_sd_reads_json_yaml_globs_and_detects_hot_updates() {
        let dir = tempdir().unwrap();
        let json_path = dir.path().join("web.json");
        let yaml_path = dir.path().join("db.yaml");

        fs::write(
            &json_path,
            r#"[{"targets": ["10.0.0.1:8080"], "labels": {"role": "web"}}]"#,
        )
        .unwrap();
        fs::write(
            &yaml_path,
            "- targets:\n    - 10.0.0.2:5432\n  labels:\n    role: db\n",
        )
        .unwrap();

        let cfg = FileSdConfig {
            files: vec![
                dir.path().join("*.json").to_string_lossy().into_owned(),
                dir.path().join("*.yaml").to_string_lossy().into_owned(),
            ],
            refresh_interval: Duration::from_secs(5),
        };

        let mut watcher = FileSdWatcher::new();
        let first = watcher.poll(&cfg).unwrap().expect("initial poll emits");
        assert_eq!(first.len(), 2);
        assert!(first.iter().any(|g| g.targets == vec!["10.0.0.1:8080"]));
        assert!(first.iter().any(|g| g.targets == vec!["10.0.0.2:5432"]));
        assert!(
            first
                .iter()
                .all(|g| g.labels.contains_key("__meta_filepath"))
        );

        // No change -> None!
        assert!(watcher.poll(&cfg).unwrap().is_none());

        // Hot update JSON file -> emits updated groups!
        fs::write(
            &json_path,
            r#"[{"targets": ["10.0.0.1:8080", "10.0.0.9:8080"], "labels": {"role": "web"}}]"#,
        )
        .unwrap();
        let second = watcher.poll(&cfg).unwrap().expect("update triggers reload");
        let total_targets: usize = second.iter().map(|g| g.targets.len()).sum();
        assert_eq!(total_targets, 3);

        // Removing YAML file triggers update!
        fs::remove_file(&yaml_path).unwrap();
        let third = watcher
            .poll(&cfg)
            .unwrap()
            .expect("deletion triggers reload");
        assert_eq!(third.len(), 1);
    }
}
