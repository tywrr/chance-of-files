//! PcloudStorage against a fake pCloud API (a small axum server on loopback), to pin down
//! what is sent and how answers are read: tokens, recursive listings, split walks around
//! hidden folders, ranged reads through getfilelink, writes, uploads and jobs.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Multipart, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use chance_of_files_core::{
    ByteRange, Done, JobState, Policy, Storage, StorageError, StorageWrite, read_capped,
};
use chance_of_files_pcloud::{PcloudConfig, PcloudStorage};
use serde_json::{Value, json};

const TOKEN: &str = "fake-token";

#[derive(Default)]
struct Fake {
    /// Absolute path to (id, Some(contents)) for files, (id, None) for folders.
    tree: BTreeMap<String, (u64, Option<Vec<u8>>)>,
    next_id: u64,
    /// "method path" for every API call.
    log: Vec<String>,
    /// Paths in the trash.
    trash: Vec<String>,
    host: String,
}

type Shared = Arc<Mutex<Fake>>;

impl Fake {
    fn add(&mut self, path: &str, data: Option<&str>) {
        self.next_id += 1;
        let id = if path == "/" { 0 } else { self.next_id };
        self.tree
            .insert(path.into(), (id, data.map(|d| d.as_bytes().to_vec())));
    }

    fn meta(&self, path: &str, recursive: bool, depth: usize, nofiles: bool) -> Value {
        let (id, data) = &self.tree[path];
        let name = if path == "/" {
            "/".to_owned()
        } else {
            path.rsplit('/').next().unwrap().to_owned()
        };
        let parent = parent_of(path);
        let parent_id = parent.and_then(|p| self.tree.get(p)).map(|(id, _)| *id);
        match data {
            Some(bytes) => json!({
                "name": name, "isfolder": false, "fileid": id, "parentfolderid": parent_id,
                "size": bytes.len(), "modified": 1_700_000_000, "contenttype": "text/plain",
            }),
            None => {
                let mut meta = json!({
                    "name": name, "isfolder": true, "folderid": id, "parentfolderid": parent_id,
                    "modified": "Tue, 14 Nov 2023 22:13:20 +0000",
                });
                if depth == 0 || recursive {
                    let children: Vec<Value> = self
                        .tree
                        .keys()
                        .filter(|p| parent_of(p) == Some(path))
                        .filter(|p| !nofiles || self.tree[*p].1.is_none())
                        .map(|p| self.meta(p, recursive, depth + 1, nofiles))
                        .collect();
                    meta["contents"] = Value::Array(children);
                }
                meta
            }
        }
    }
}

fn parent_of(path: &str) -> Option<&str> {
    if path == "/" {
        return None;
    }
    let (parent, _) = path.rsplit_once('/')?;
    Some(if parent.is_empty() { "/" } else { parent })
}

fn err(code: i64, text: &str) -> Value {
    json!({"result": code, "error": text})
}

async fn api(
    State(fake): State<Shared>,
    Path(method): Path<String>,
    Query(query): Query<BTreeMap<String, String>>,
    body: Bytes,
) -> Response {
    let form = form_pairs(&body);
    let mut params = query;
    params.extend(form);
    let mut fake = fake.lock().unwrap();
    let path = params.get("path").cloned().unwrap_or_default();
    fake.log.push(format!("{method} {path}"));
    if params.get("access_token").map(String::as_str) != Some(TOKEN) {
        return axum::Json(err(2094, "Invalid 'access_token' provided.")).into_response();
    }
    let answer = match method.as_str() {
        "userinfo" => json!({"result": 0, "email": "x@example.com"}),
        "listfolder" => match fake.tree.get(&path) {
            Some((_, None)) => {
                let recursive = params.get("recursive").is_some_and(|v| v == "1");
                let nofiles = params.get("nofiles").is_some_and(|v| v == "1");
                json!({"result": 0, "metadata": fake.meta(&path, recursive, 0, nofiles)})
            }
            _ => err(2005, "Directory does not exist."),
        },
        "stat" => match fake.tree.get(&path) {
            Some((_, Some(_))) => {
                json!({"result": 0, "metadata": fake.meta(&path, false, 1, false)})
            }
            _ => err(2009, "File not found."),
        },
        "checksumfile" => json!({"result": 0, "sha1": "ABC", "md5": "def"}),
        "getfilelink" => match fake.tree.get(&path) {
            Some((id, Some(_))) => {
                json!({"result": 0, "hosts": ["evil.example.com", fake.host.clone()],
                                         "path": format!("/dl/{id}")})
            }
            _ => err(2009, "File not found."),
        },
        "createfolderifnotexists" => match fake.tree.get(&path) {
            Some((_, Some(_))) => err(2004, "File or folder already exists."),
            found => {
                if found.is_none() {
                    fake.add(&path, None);
                }
                json!({"result": 0, "metadata": fake.meta(&path, false, 1, false)})
            }
        },
        "renamefile" | "renamefolder" => {
            let to = params["topath"].clone();
            if fake.tree.contains_key(&to) {
                err(2004, "File or folder already exists.")
            } else {
                let moved: Vec<String> = fake
                    .tree
                    .keys()
                    .filter(|p| **p == path || p.starts_with(&format!("{path}/")))
                    .cloned()
                    .collect();
                for old in moved {
                    let value = fake.tree.remove(&old).unwrap();
                    fake.tree
                        .insert(format!("{to}{}", &old[path.len()..]), value);
                }
                json!({"result": 0, "metadata": fake.meta(&to, false, 1, false)})
            }
        }
        "copyfile" => {
            let to = params["topath"].clone();
            let data = fake.tree[&path].1.clone();
            fake.next_id += 1;
            let id = fake.next_id;
            fake.tree.insert(to.clone(), (id, data));
            json!({"result": 0, "metadata": fake.meta(&to, false, 1, false)})
        }
        "copyfolder" => {
            let from_id: u64 = params["folderid"].parse().unwrap();
            let to_id: u64 = params["tofolderid"].parse().unwrap();
            let find = |id: u64| {
                fake.tree
                    .iter()
                    .find(|(_, (i, d))| *i == id && d.is_none())
                    .map(|(p, _)| p.clone())
                    .unwrap()
            };
            let (from, to) = (find(from_id), find(to_id));
            let copies: Vec<(String, Option<Vec<u8>>)> = fake
                .tree
                .iter()
                .filter(|(p, _)| p.starts_with(&format!("{from}/")))
                .map(|(p, (_, d))| (format!("{to}{}", &p[from.len()..]), d.clone()))
                .collect();
            for (p, d) in copies {
                fake.next_id += 1;
                let id = fake.next_id;
                fake.tree.insert(p, (id, d));
            }
            json!({"result": 0, "metadata": fake.meta(&to, false, 1, false)})
        }
        "deletefile" | "deletefolderrecursive" => {
            let gone: Vec<String> = fake
                .tree
                .keys()
                .filter(|p| **p == path || p.starts_with(&format!("{path}/")))
                .cloned()
                .collect();
            for p in gone {
                fake.tree.remove(&p);
            }
            fake.trash.push(path.clone());
            json!({"result": 0})
        }
        "diff" => json!({"result": 0, "diffid": 42, "entries": []}),
        other => err(1, &format!("fake has no {other}")),
    };
    axum::Json(answer).into_response()
}

/// A small application/x-www-form-urlencoded parser, enough for the fake.
fn form_pairs(body: &[u8]) -> BTreeMap<String, String> {
    fn decode(s: &str) -> String {
        let bytes = s.replace('+', " ").into_bytes();
        let mut out = Vec::new();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' && i + 2 < bytes.len() {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap();
                out.push(u8::from_str_radix(hex, 16).unwrap());
                i += 3;
            } else {
                out.push(bytes[i]);
                i += 1;
            }
        }
        String::from_utf8(out).unwrap()
    }
    std::str::from_utf8(body)
        .unwrap_or("")
        .split('&')
        .filter_map(|kv| kv.split_once('='))
        .map(|(k, v)| (decode(k), decode(v)))
        .collect()
}

async fn upload(
    State(fake): State<Shared>,
    Query(params): Query<BTreeMap<String, String>>,
    mut multipart: Multipart,
) -> Response {
    let mut data = Vec::new();
    while let Some(field) = multipart.next_field().await.unwrap() {
        data.extend_from_slice(&field.bytes().await.unwrap());
    }
    let mut fake = fake.lock().unwrap();
    if params.get("access_token").map(String::as_str) != Some(TOKEN) {
        return axum::Json(err(2094, "bad token")).into_response();
    }
    let parent = params["path"].clone();
    let path = if parent == "/" {
        format!("/{}", params["filename"])
    } else {
        format!("{parent}/{}", params["filename"])
    };
    fake.log.push(format!("uploadfile {path}"));
    fake.next_id += 1;
    let id = fake.next_id;
    fake.tree.insert(path.clone(), (id, Some(data)));
    let meta = fake.meta(&path, false, 1, false);
    axum::Json(json!({"result": 0, "metadata": [meta], "fileids": [id]})).into_response()
}

async fn download(State(fake): State<Shared>, Path(id): Path<u64>, headers: HeaderMap) -> Response {
    let fake = fake.lock().unwrap();
    let Some(data) = fake
        .tree
        .values()
        .find(|(i, d)| *i == id && d.is_some())
        .and_then(|(_, d)| d.clone())
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let range = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("bytes="))
        .and_then(|v| v.split_once('-'))
        .map(|(a, b)| (a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap()));
    match range {
        Some((start, end)) => {
            let end = end.min(data.len() - 1);
            (
                StatusCode::PARTIAL_CONTENT,
                [(
                    header::CONTENT_RANGE,
                    format!("bytes {start}-{end}/{}", data.len()),
                )],
                data[start..=end].to_vec(),
            )
                .into_response()
        }
        None => data.into_response(),
    }
}

async fn start() -> (PcloudStorage, Shared) {
    let mut fake = Fake::default();
    for dir in [
        "/",
        "/Backups",
        "/Backups/Immich",
        "/Crypto Folder",
        "/Notes",
        "/Notes/deep",
    ] {
        fake.add(dir, None);
    }
    for (file, data) in [
        ("/Backups/Immich/IMG_1.jpg", "jpg"),
        ("/Crypto Folder/keys.txt", "secret"),
        ("/Notes/todo.md", "0123456789"),
        ("/Notes/deep/a b#?&.txt", "odd"),
        ("/readme.txt", "hello"),
    ] {
        fake.add(file, Some(data));
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    fake.host = addr.to_string();
    let shared = Arc::new(Mutex::new(fake));
    let app = Router::new()
        .route("/uploadfile", post(upload))
        .route("/{method}", post(api))
        .route("/dl/{id}", get(download))
        .with_state(shared.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let storage = PcloudStorage::new(PcloudConfig {
        api: format!("http://{addr}"),
        token: TOKEN.into(),
        max_listing_bytes: 1_000_000,
        staging: Some(std::env::temp_dir()),
    })
    .unwrap();
    (storage, shared)
}

fn policy() -> Policy {
    Policy::new(&["/Crypto Folder"], &["/Backups/Immich"], &[] as &[&str]).unwrap()
}

#[tokio::test]
async fn walks_around_hidden_folders() {
    let (storage, fake) = start().await;
    let p = policy();
    let root = p.check("/").unwrap();
    let hidden = vec![p.check("/Notes/deep").unwrap()];
    let mut paths: Vec<String> = storage
        .walk(&root, &hidden)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.path)
        .collect();
    paths.sort();
    // The excluded folder's own entry stays; nothing under it is listed.
    assert!(paths.contains(&"/Notes/deep".to_owned()));
    assert!(!paths.iter().any(|p| p.starts_with("/Notes/deep/")));
    assert!(paths.contains(&"/Backups/Immich/IMG_1.jpg".to_owned()));
    let log = fake.lock().unwrap().log.clone();
    assert!(
        !log.iter().any(|l| l == "listfolder /Notes/deep"),
        "{log:?}"
    );

    // No exclusions: one recursive call.
    fake.lock().unwrap().log.clear();
    let all = storage
        .walk(&p.check("/Notes").unwrap(), &[])
        .await
        .unwrap();
    assert_eq!(all.len(), 3);
    assert_eq!(fake.lock().unwrap().log, vec!["listfolder /Notes"]);
    let file = all.iter().find(|e| e.name == "todo.md").unwrap();
    assert_eq!(file.size, Some(10));
    assert_eq!(file.modified.as_deref(), Some("2023-11-14T22:13:20Z"));
    assert!(file.id.as_deref().unwrap().starts_with('f'));
    let dir = all.iter().find(|e| e.name == "deep").unwrap();
    assert_eq!(dir.modified.as_deref(), Some("2023-11-14T22:13:20Z"));
}

#[tokio::test]
async fn big_trees_are_walked_a_level_at_a_time() {
    let (_, fake) = start().await;
    let addr = fake.lock().unwrap().host.clone();
    // Big enough for one level of any folder, too small for a recursive listing of /.
    let storage = PcloudStorage::new(PcloudConfig {
        api: format!("http://{addr}"),
        token: TOKEN.into(),
        max_listing_bytes: 900,
        staging: None,
    })
    .unwrap();
    let p = policy();
    let mut paths: Vec<String> = storage
        .walk(&p.check("/").unwrap(), &[])
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.path)
        .collect();
    paths.sort();
    let mut expected: Vec<String> = fake
        .lock()
        .unwrap()
        .tree
        .keys()
        .filter(|k| *k != "/")
        .cloned()
        .collect();
    expected.sort();
    assert_eq!(paths, expected);
}

#[tokio::test]
async fn stats_files_and_folders() {
    let (storage, _) = start().await;
    let p = policy();
    let file = storage
        .stat(&p.check("/Notes/todo.md").unwrap(), true)
        .await
        .unwrap();
    assert_eq!(file.size, Some(10));
    assert_eq!(file.hashes.len(), 2);
    assert_eq!(file.hashes[0].1, "abc");
    let dir = storage
        .stat(&p.check("/Notes").unwrap(), false)
        .await
        .unwrap();
    assert!(dir.is_dir);
    assert!(matches!(
        storage.stat(&p.check("/nope").unwrap(), false).await,
        Err(StorageError::NotFound(_))
    ));
}

#[tokio::test]
async fn reads_ranges_from_pcloud_hosts_only() {
    let (storage, _) = start().await;
    let p = policy();
    let path = p.check("/Notes/todo.md").unwrap();
    let all = read_capped(storage.open(&path, None).await.unwrap(), 100)
        .await
        .unwrap();
    assert_eq!(all, b"0123456789");
    let part = storage
        .open(
            &path,
            Some(ByteRange {
                offset: 3,
                length: 4,
            }),
        )
        .await
        .unwrap();
    assert_eq!(read_capped(part, 100).await.unwrap(), b"3456");
    let past = storage
        .open(
            &path,
            Some(ByteRange {
                offset: 50,
                length: 4,
            }),
        )
        .await
        .unwrap();
    assert!(read_capped(past, 100).await.unwrap().is_empty());
    let odd = p.check("/Notes/deep/a b#?&.txt").unwrap();
    assert_eq!(
        read_capped(storage.open(&odd, None).await.unwrap(), 100)
            .await
            .unwrap(),
        b"odd"
    );
}

#[tokio::test]
async fn writes() {
    let (storage, fake) = start().await;
    let p = policy();
    let made = storage.mkdir(&p.check("/New/a/b").unwrap()).await.unwrap();
    assert!(made.is_dir);
    assert!(fake.lock().unwrap().tree.contains_key("/New/a/b"));

    let wrote = storage
        .put_bytes(
            Bytes::from_static(b"hi there"),
            &p.check("/New/hi.txt").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrote.size, Some(8));

    let moved = storage
        .rename(
            &p.check("/New/hi.txt").unwrap(),
            &p.check("/New/a/hello.txt").unwrap(),
        )
        .await
        .unwrap();
    assert!(matches!(moved, Done::Now(e) if e.path == "/New/a/hello.txt"));

    // A file over a file: the old one goes to the trash first.
    storage
        .put_bytes(Bytes::from_static(b"old"), &p.check("/New/x.txt").unwrap())
        .await
        .unwrap();
    storage
        .rename(
            &p.check("/New/a/hello.txt").unwrap(),
            &p.check("/New/x.txt").unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fake.lock().unwrap().trash, vec!["/New/x.txt"]);

    let Done::Job(job) = storage
        .copy(&p.check("/Notes").unwrap(), &p.check("/Copy").unwrap())
        .await
        .unwrap()
    else {
        panic!("folder copy should be a job");
    };
    for _ in 0..50 {
        if storage.job(&job).await.unwrap().state == JobState::Done {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(storage.job(&job).await.unwrap().state, JobState::Done);
    assert!(
        fake.lock()
            .unwrap()
            .tree
            .contains_key("/Copy/deep/a b#?&.txt")
    );

    let Done::Job(job) = storage.trash(&p.check("/Copy").unwrap()).await.unwrap() else {
        panic!("folder trash should be a job");
    };
    for _ in 0..50 {
        if storage.job(&job).await.unwrap().state == JobState::Done {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!fake.lock().unwrap().tree.contains_key("/Copy"));
    assert_eq!(
        storage
            .job(&chance_of_files_core::JobId("p-unknown".into()))
            .await
            .unwrap()
            .state,
        JobState::Lost
    );

    // Uploads from the staging folder only.
    let staged = std::env::temp_dir().join(format!("cof-pcloud-test-{}", std::process::id()));
    std::fs::write(&staged, b"staged bytes").unwrap();
    let up = storage
        .put_local(&staged, &p.check("/New/staged.bin").unwrap())
        .await
        .unwrap();
    std::fs::remove_file(&staged).unwrap();
    assert_eq!(up.size, Some(12));
    assert!(matches!(
        storage
            .put_local(std::path::Path::new("/etc/passwd"), &p.check("/x").unwrap())
            .await,
        Err(StorageError::InvalidPath(_))
    ));
}

#[tokio::test]
async fn bad_token_says_what_to_do() {
    let (_, fake) = start().await;
    let addr = fake.lock().unwrap().host.clone();
    let storage = PcloudStorage::new(PcloudConfig {
        api: format!("http://{addr}"),
        token: "wrong".into(),
        max_listing_bytes: 1_000_000,
        staging: None,
    })
    .unwrap();
    let e = storage.health().await.unwrap_err();
    assert!(e.to_string().contains("access token"), "{e}");
}

#[tokio::test]
async fn diff_head() {
    let (storage, _) = start().await;
    assert_eq!(storage.diff_head().await.unwrap(), 42);
}
