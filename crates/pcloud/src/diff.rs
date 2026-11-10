//! pCloud's change feed (`diff`): every create, change, move and delete on the account, in
//! order, each with a `diffid`. The server waits on it and asks the index to re-walk the
//! folders an event touched, instead of waiting for the next scheduled walk.

use serde::Deserialize;

use crate::Meta;

#[derive(Debug, Deserialize)]
pub(crate) struct Answer {
    #[serde(default)]
    pub(crate) diffid: u64,
    #[serde(default)]
    entries: Vec<RawEvent>,
}

#[derive(Debug, Deserialize)]
struct RawEvent {
    #[serde(default)]
    diffid: u64,
    #[serde(default)]
    event: String,
    metadata: Option<Meta>,
}

/// One change, as the folders it touched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffEvent {
    /// pCloud's event name, e.g. `createfile`, `modifyfolder`, `deletefile`.
    pub event: String,
    /// The folders whose listing changed, as backend ids (`d123`): the parent of the entry,
    /// and for folder events the folder itself.
    pub folders: Vec<String>,
}

/// The events after a `diffid`, and the `diffid` to continue from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffBatch {
    pub diffid: u64,
    pub events: Vec<DiffEvent>,
}

/// Events that change the file tree; the rest (shares, account changes) are dropped.
fn tree_event(event: &str) -> bool {
    matches!(
        event,
        "createfolder"
            | "deletefolder"
            | "modifyfolder"
            | "createfile"
            | "modifyfile"
            | "deletefile"
    )
}

pub(crate) fn batch(answer: Answer, after: u64) -> DiffBatch {
    let mut diffid = answer.diffid.max(after);
    let mut events = Vec::new();
    for raw in answer.entries {
        diffid = diffid.max(raw.diffid);
        if !tree_event(&raw.event) {
            continue;
        }
        let Some(meta) = raw.metadata else { continue };
        let mut folders = Vec::new();
        if let Some(parent) = meta.parentfolderid {
            folders.push(format!("d{parent}"));
        }
        if meta.isfolder
            && let Some(id) = meta.folderid
        {
            folders.push(format!("d{id}"));
        }
        if !folders.is_empty() {
            events.push(DiffEvent {
                event: raw.event,
                folders,
            });
        }
    }
    DiffBatch { diffid, events }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_tree_events_and_the_newest_id() {
        let answer: Answer = serde_json::from_str(
            r#"{"result":0,"diffid":7,"entries":[
                {"diffid":5,"event":"createfile","metadata":{"name":"a.txt","fileid":9,"parentfolderid":3}},
                {"diffid":6,"event":"modifyuserinfo"},
                {"diffid":7,"event":"modifyfolder","metadata":{"name":"b","isfolder":true,"folderid":4,"parentfolderid":0}}
            ]}"#,
        )
        .unwrap();
        let batch = batch(answer, 4);
        assert_eq!(batch.diffid, 7);
        assert_eq!(
            batch.events,
            vec![
                DiffEvent {
                    event: "createfile".into(),
                    folders: vec!["d3".into()]
                },
                DiffEvent {
                    event: "modifyfolder".into(),
                    folders: vec!["d0".into(), "d4".into()]
                },
            ]
        );
    }
}
