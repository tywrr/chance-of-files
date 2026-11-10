//! Follows pCloud's change feed (`diff`) and asks the index to re-walk the folders that
//! changed, so changes made in pCloud's apps show up in a minute instead of at the next
//! scheduled walk. The scheduled walks keep running as a backstop.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use chance_of_files_core::Index;
use chance_of_files_index::IndexHandle;

use crate::backend::AnyStorage;

/// How long one `diff` call waits for something to happen.
const WAIT: Duration = Duration::from_secs(600);
/// After the first change, how long to gather more before re-walking.
const SETTLE: Duration = Duration::from_secs(20);
/// More folders than this in one round: re-walk the root instead.
const MAX_FOLDERS: usize = 20;

/// Runs forever; returns at once unless `storage` is the pCloud backend.
pub async fn follow(storage: Arc<AnyStorage>, index: Arc<IndexHandle>) {
    let Some(storage) = storage.pcloud() else {
        return;
    };
    let mut backoff = Duration::from_secs(5);
    let mut head = loop {
        match storage.diff_head().await {
            Ok(id) => break id,
            Err(e) => {
                tracing::warn!(error = %e, "pCloud change feed: can't read its position yet");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(600));
            }
        }
    };
    tracing::info!(diffid = head, "following pCloud's change feed");
    backoff = Duration::from_secs(5);
    loop {
        let batch = match storage.diff_after(head, WAIT).await {
            Ok(batch) => batch,
            Err(e) => {
                tracing::warn!(error = %e, "pCloud change feed failed; retrying");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(600));
                continue;
            }
        };
        backoff = Duration::from_secs(5);
        head = batch.diffid;
        if batch.events.is_empty() {
            continue;
        }
        let mut ids: BTreeSet<String> = batch.events.into_iter().flat_map(|e| e.folders).collect();
        // A sync client usually changes many things at once: gather them into one round.
        tokio::time::sleep(SETTLE).await;
        if let Ok(more) = storage.diff_after(head, Duration::from_secs(2)).await {
            head = more.diffid;
            ids.extend(more.events.into_iter().flat_map(|e| e.folders));
        }
        let (paths, unknown) = resolve(&index, &ids);
        let targets = targets(paths, unknown);
        tracing::info!(folders = ?targets, "pCloud reported changes; re-walking");
        for path in targets {
            // Hidden or outside every root: nothing to do.
            if let Err(e) = index.refresh(Some(&path), false) {
                tracing::debug!(path = %path, error = %e, "no re-walk");
            }
        }
    }
}

/// The indexed paths of folder ids, and whether some weren't in the index (new folders, or
/// folders the index hasn't seen yet).
fn resolve(index: &IndexHandle, ids: &BTreeSet<String>) -> (BTreeSet<String>, bool) {
    let mut paths = BTreeSet::new();
    let mut unknown = false;
    for id in ids {
        match index.path_of_id(id) {
            Some(path) => {
                paths.insert(path);
            }
            None => unknown = true,
        }
    }
    (paths, unknown)
}

/// The folders to re-walk: the given ones without those inside another, or `/` when there
/// are too many. Changes that couldn't be placed add `/` to the known ones: a walk of `/`
/// skips the other roots (such as a photo backup), so their folders still get their own.
fn targets(paths: BTreeSet<String>, unknown: bool) -> Vec<String> {
    if paths.len() > MAX_FOLDERS {
        return vec!["/".to_owned()];
    }
    let mut out = dedupe(paths.into_iter().collect());
    if unknown && !out.iter().any(|p| p == "/") {
        out.insert(0, "/".to_owned());
    }
    out
}

/// Sorted, without folders inside another kept folder (`/` aside: see [`targets`]).
fn dedupe(mut paths: Vec<String>) -> Vec<String> {
    paths.sort();
    paths.dedup();
    let mut out: Vec<String> = Vec::new();
    for path in paths {
        let inside = out
            .iter()
            .any(|kept| kept != "/" && path.starts_with(&format!("{kept}/")));
        if !inside {
            out.push(path);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(paths: &[&str]) -> BTreeSet<String> {
        paths.iter().map(|p| (*p).to_owned()).collect()
    }

    #[test]
    fn nested_folders_collapse() {
        assert_eq!(
            targets(set(&["/a", "/a/b", "/c"]), false),
            vec!["/a".to_owned(), "/c".to_owned()]
        );
    }

    #[test]
    fn unknown_changes_walk_the_root() {
        assert_eq!(
            targets(set(&["/Backups/Immich/2026"]), true),
            vec!["/".to_owned(), "/Backups/Immich/2026".to_owned()]
        );
        let many: Vec<String> = (0..30).map(|i| format!("/f{i}")).collect();
        let many: BTreeSet<String> = many.into_iter().collect();
        assert_eq!(targets(many, false), vec!["/".to_owned()]);
    }
}
