//! A [`Storage`] over pCloud's own HTTP API (<https://docs.pcloud.com>), signed in with an
//! OAuth access token of the owner's registered app. It replaces `rclone rcd` in the pod: one
//! container fewer, and pCloud's `diff` change feed instead of polling.
//!
//! What it relies on:
//!
//! - **Only the calls in [`Method`] can be sent.** None of them deletes for good: `deletefile`
//!   and `deletefolderrecursive` put things in pCloud's trash, and nothing here can empty the
//!   trash, delete revisions, or make public links.
//! - **Paths, not ids.** pCloud takes a `path` on every call this backend makes, so a
//!   [`CheckedPath`] goes straight to pCloud and no id-to-path cache can go stale.
//! - **`listfolder recursive=1` is one call for a whole tree** (pCloud says listing even the
//!   root is cheap). Walks with excluded paths below them are split around those paths with
//!   [`split_walk_each`], so hidden folders are never fetched.
//! - **Reads go through `getfilelink`**: a short-lived URL on one of pCloud's content hosts,
//!   fetched with a `Range` header. The host must be a `*.pcloud.com` name (or, in tests, the
//!   loopback fake), so a bad answer can't point the core anywhere else.
//! - **Folder copies and deletes run as background tasks** ([`Done::Job`]), tracked in memory;
//!   after a restart they are [`JobState::Lost`], and the core re-walks what they touched.
//!   File operations and folder renames are single calls and finish at once.
//! - The token goes in the form body (or the query string for uploads), over TLS only, and is
//!   never logged: [`fmt::Debug`] leaves it out and transport errors drop the URL.

pub mod diff;

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use chance_of_files_core::{
    ByteRange, ByteStream, Capabilities, CheckedPath, Done, Entry, HashKind, JobId, JobInfo,
    JobState, PathSet, Storage, StorageError, StorageWrite, split_walk_each, time,
};
use futures_util::StreamExt;
use reqwest::header::{CONTENT_RANGE, RANGE};
use reqwest::{StatusCode, Url};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

pub use diff::{DiffBatch, DiffEvent};

/// The pCloud API calls this client can make. A closed set, so nothing else can be sent by
/// mistake (no `trash_clear`, no `deletefile` outside the trash path, no public links).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    UserInfo,
    ListFolder,
    Stat,
    ChecksumFile,
    GetFileLink,
    CreateFolderIfNotExists,
    RenameFile,
    RenameFolder,
    CopyFile,
    CopyFolder,
    /// To pCloud's trash.
    DeleteFile,
    /// A folder and everything in it, to pCloud's trash.
    DeleteFolderRecursive,
    UploadFile,
    Diff,
}

impl Method {
    pub fn name(self) -> &'static str {
        match self {
            Self::UserInfo => "userinfo",
            Self::ListFolder => "listfolder",
            Self::Stat => "stat",
            Self::ChecksumFile => "checksumfile",
            Self::GetFileLink => "getfilelink",
            Self::CreateFolderIfNotExists => "createfolderifnotexists",
            Self::RenameFile => "renamefile",
            Self::RenameFolder => "renamefolder",
            Self::CopyFile => "copyfile",
            Self::CopyFolder => "copyfolder",
            Self::DeleteFile => "deletefile",
            Self::DeleteFolderRecursive => "deletefolderrecursive",
            Self::UploadFile => "uploadfile",
            Self::Diff => "diff",
        }
    }
}

/// Where pCloud is and how to sign in.
#[derive(Clone)]
pub struct PcloudConfig {
    /// The API host for the account's region: `api.pcloud.com` (US) or `eapi.pcloud.com`
    /// (Europe). A full `https://` URL also works; `http://` only to loopback, for tests.
    pub api: String,
    /// The OAuth access token (`PCLOUD_TOKEN`). pCloud's tokens don't expire; revoke one in
    /// pCloud's settings under apps.
    pub token: String,
    /// Most bytes of one API answer taken in (a recursive listing of 133k entries is ~35 MB).
    pub max_listing_bytes: u64,
    /// Where upload links stage their parts. `put_local` uploads only files directly in it.
    pub staging: Option<PathBuf>,
}

impl fmt::Debug for PcloudConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PcloudConfig")
            .field("api", &self.api)
            .field("max_listing_bytes", &self.max_listing_bytes)
            .field("staging", &self.staging)
            .finish_non_exhaustive()
    }
}

struct JobRecord {
    state: JobState,
    started: i64,
    what: String,
}

pub struct PcloudStorage {
    http: reqwest::Client,
    /// `https://api.pcloud.com`, no trailing slash.
    api: Url,
    token: String,
    /// The fake in tests: plain-HTTP API and content hosts on loopback.
    loopback: bool,
    /// EU accounts get SHA-256 from `checksumfile`, US ones MD5.
    eu: bool,
    max_listing_bytes: u64,
    staging: Option<PathBuf>,
    jobs: Arc<Mutex<HashMap<String, JobRecord>>>,
}

impl fmt::Debug for PcloudStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never the token.
        f.debug_struct("PcloudStorage")
            .field("api", &self.api.as_str())
            .finish_non_exhaustive()
    }
}

/// How long a single API call may take, uploads and the blocking `diff` aside.
const CALL_TIMEOUT: Duration = Duration::from_secs(170);

impl PcloudStorage {
    pub fn new(config: PcloudConfig) -> Result<Self, String> {
        let text = config.api.trim();
        let with_scheme = if text.contains("://") {
            text.to_owned()
        } else {
            format!("https://{text}")
        };
        let api = Url::parse(&with_scheme)
            .map_err(|e| format!("pcloud api {:?} is not a host or URL: {e}", config.api))?;
        let host = api.host_str().unwrap_or("").to_ascii_lowercase();
        let loopback = is_loopback(&host);
        match api.scheme() {
            "https" if is_pcloud_host(&host) => {}
            "http" if loopback => {}
            _ => {
                return Err(format!(
                    "pcloud api must be api.pcloud.com or eapi.pcloud.com over https (got {:?})",
                    config.api
                ));
            }
        }
        if !api.username().is_empty() || api.password().is_some() || api.query().is_some() {
            return Err("pcloud api must not carry credentials or a query".into());
        }
        if (api.path() != "/" && !api.path().is_empty()) && !loopback {
            return Err("pcloud api must be a bare host, without a path".into());
        }
        let token = access_token(&config.token)?;
        if token.is_empty() || token.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return Err("PCLOUD_TOKEN is empty or has spaces in it".into());
        }
        if let Some(staging) = &config.staging
            && !staging.is_absolute()
        {
            return Err(format!(
                "the staging folder {} must be an absolute path",
                staging.display()
            ));
        }
        let http = client()?;
        Ok(Self {
            http,
            eu: host.starts_with("eapi."),
            api,
            token,
            loopback,
            max_listing_bytes: config.max_listing_bytes,
            staging: config.staging,
            jobs: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// The API host, for logs.
    pub fn host(&self) -> &str {
        self.api.host_str().unwrap_or("")
    }

    fn url(&self, method: Method) -> Url {
        let mut url = self.api.clone();
        let base = url.path().trim_end_matches('/').to_owned();
        url.set_path(&format!("{base}/{}", method.name()));
        url
    }

    /// One API call: a form POST with the token, answered with JSON whose `result` is 0.
    async fn call<T: DeserializeOwned + Send + 'static>(
        &self,
        method: Method,
        params: &[(&str, String)],
        subject: &str,
    ) -> Result<T, StorageError> {
        self.call_with(method, params, subject, CALL_TIMEOUT).await
    }

    async fn call_with<T: DeserializeOwned + Send + 'static>(
        &self,
        method: Method,
        params: &[(&str, String)],
        subject: &str,
        timeout: Duration,
    ) -> Result<T, StorageError> {
        let mut form: Vec<(&str, &str)> = vec![
            ("access_token", self.token.as_str()),
            ("timeformat", "timestamp"),
        ];
        form.extend(params.iter().map(|(k, v)| (*k, v.as_str())));
        let response = self
            .http
            .post(self.url(method))
            .timeout(timeout)
            .form(&form)
            .send()
            .await
            .map_err(|e| transport_error(method.name(), e))?;
        self.answer(method, response, subject).await
    }

    /// Reads and checks an API answer: HTTP 200, at most `max_listing_bytes`, `result` 0.
    async fn answer<T: DeserializeOwned + Send + 'static>(
        &self,
        method: Method,
        response: reqwest::Response,
        subject: &str,
    ) -> Result<T, StorageError> {
        let status = response.status();
        if !status.is_success() {
            return Err(StorageError::Backend(format!(
                "pCloud answered {} with HTTP {status}",
                method.name()
            )));
        }
        let body = read_body(response, self.max_listing_bytes, method, subject).await?;
        let subject = subject.to_owned();
        // Big listings are parsed off the async threads.
        tokio::task::spawn_blocking(move || parse_answer::<T>(method, &body, &subject))
            .await
            .map_err(|e| StorageError::Backend(format!("pCloud answer parser failed: {e}")))?
    }

    /// Lists a folder, recursively or one level, and hands every entry below it to `each`.
    async fn list_each(
        &self,
        dir: &CheckedPath,
        recursive: bool,
        each: &mut (dyn FnMut(Entry) + Send),
    ) -> Result<(), StorageError> {
        let mut params = vec![("path", dir.as_str().to_owned())];
        if recursive {
            params.push(("recursive", "1".into()));
        }
        let answer: MetadataAnswer = self.call(Method::ListFolder, &params, dir.as_str()).await?;
        let folder = answer.metadata;
        if !folder.isfolder {
            return Err(StorageError::NotADirectory(dir.to_string()));
        }
        // Iterative, so a deep tree can't overflow the stack.
        let mut stack: Vec<(String, Vec<Meta>)> = vec![(dir.as_str().to_owned(), folder.contents)];
        while let Some((parent, contents)) = stack.pop() {
            for mut meta in contents {
                if meta.isdeleted {
                    continue;
                }
                let path = join(&parent, &meta.name);
                let children = std::mem::take(&mut meta.contents);
                let is_dir = meta.isfolder;
                each(entry(meta, path.clone()));
                if is_dir && recursive && !children.is_empty() {
                    stack.push((path, children));
                }
            }
        }
        Ok(())
    }

    /// Everything under `dir` (nothing excluded there): one recursive listing, or, when that
    /// answer is over `max_listing_bytes`, one level here and the same for each subfolder, so a
    /// huge tree costs more calls instead of failing.
    fn walk_whole<'a>(
        &'a self,
        dir: &'a CheckedPath,
        each: &'a mut (dyn FnMut(Entry) + Send),
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), StorageError>> + Send + 'a>> {
        Box::pin(async move {
            // Entries are buffered so a listing cut off by the cap hands nothing over twice.
            let mut whole = Vec::new();
            match self.list_each(dir, true, &mut |e| whole.push(e)).await {
                Ok(()) => {
                    whole.into_iter().for_each(&mut *each);
                    return Ok(());
                }
                Err(StorageError::TooManyEntries(_)) => {}
                Err(e) => return Err(e),
            }
            drop(whole);
            let children = self.list(dir).await?;
            let folders: Vec<String> = children
                .iter()
                .filter(|e| e.is_dir)
                .map(|e| e.name.clone())
                .collect();
            children.into_iter().for_each(&mut *each);
            for name in folders {
                self.walk_whole(&dir.child(&name), &mut *each).await?;
            }
            Ok(())
        })
    }

    /// `stat` only knows files; a folder is looked up with a one-level `listfolder`.
    async fn stat_meta(&self, path: &CheckedPath) -> Result<Meta, StorageError> {
        let params = [("path", path.as_str().to_owned())];
        match self
            .call::<MetadataAnswer>(Method::Stat, &params, path.as_str())
            .await
        {
            Ok(answer) => Ok(answer.metadata),
            Err(StorageError::NotFound(_) | StorageError::IsADirectory(_)) => {
                let params = [
                    ("path", path.as_str().to_owned()),
                    ("nofiles", "1".to_owned()),
                ];
                let mut answer: MetadataAnswer = self
                    .call(Method::ListFolder, &params, path.as_str())
                    .await?;
                answer.metadata.contents.clear();
                Ok(answer.metadata)
            }
            Err(e) => Err(e),
        }
    }

    async fn hashes(&self, path: &CheckedPath) -> Result<Vec<(HashKind, String)>, StorageError> {
        let params = [("path", path.as_str().to_owned())];
        let answer: Checksums = self
            .call(Method::ChecksumFile, &params, path.as_str())
            .await?;
        let mut out = Vec::new();
        for (kind, value) in [
            (HashKind::Sha1, answer.sha1),
            (HashKind::Md5, answer.md5),
            (HashKind::Sha256, answer.sha256),
        ] {
            if let Some(value) = value.filter(|v| !v.is_empty()) {
                out.push((kind, value.to_ascii_lowercase()));
            }
        }
        Ok(out)
    }

    /// A content URL for a file, checked to be on pCloud (or the loopback fake).
    async fn file_url(&self, path: &CheckedPath) -> Result<Url, StorageError> {
        let params = [
            ("path", path.as_str().to_owned()),
            ("forcedownload", "1".to_owned()),
        ];
        let link: FileLink = self
            .call(Method::GetFileLink, &params, path.as_str())
            .await?;
        let scheme = if self.loopback { "http" } else { "https" };
        for host in &link.hosts {
            let host_only = host.split(':').next().unwrap_or("").to_ascii_lowercase();
            let allowed = if self.loopback {
                is_loopback(&host_only)
            } else {
                is_pcloud_host(&host_only)
            };
            if !allowed || !link.path.starts_with('/') {
                continue;
            }
            if let Ok(url) = Url::parse(&format!("{scheme}://{host}{}", link.path)) {
                return Ok(url);
            }
        }
        Err(StorageError::Backend(format!(
            "pCloud gave no usable download host for {path}"
        )))
    }

    fn staging(&self) -> Result<&Path, StorageError> {
        self.staging.as_deref().ok_or_else(|| {
            StorageError::Unsupported("uploads need a staging folder ([links] staging)".into())
        })
    }

    /// Uploads `body` (`len` bytes) as `to`, replacing a file there; pCloud keeps the old one
    /// as a revision.
    async fn upload(
        &self,
        body: reqwest::Body,
        len: u64,
        to: &CheckedPath,
    ) -> Result<Entry, StorageError> {
        let (parent, name) = split_parent(to.as_str())
            .ok_or_else(|| StorageError::InvalidPath("can't write the root itself".into()))?;
        let mut url = self.url(Method::UploadFile);
        url.query_pairs_mut()
            .append_pair("access_token", &self.token)
            .append_pair("timeformat", "timestamp")
            .append_pair("path", parent)
            .append_pair("filename", name)
            .append_pair("nopartial", "1");
        let part = reqwest::multipart::Part::stream_with_length(body, len)
            .file_name(name.to_owned())
            .mime_str("application/octet-stream")
            .map_err(|e| StorageError::Backend(format!("upload part: {e}")))?;
        let form = reqwest::multipart::Form::new().part("file", part);
        // An hour covers 5 GB at ~1.5 MB/s; parts come from the local volume.
        let response = self
            .http
            .post(url)
            .timeout(Duration::from_secs(3600))
            .multipart(form)
            .send()
            .await
            .map_err(|e| transport_error("uploadfile", e))?;
        let answer: UploadAnswer = self
            .answer(Method::UploadFile, response, to.as_str())
            .await?;
        let meta = answer.metadata.into_iter().next().ok_or_else(|| {
            StorageError::Backend(format!("pCloud's upload of {to} returned no file"))
        })?;
        if meta.size.is_some_and(|size| size != len) {
            return Err(StorageError::Backend(format!(
                "pCloud stored {to} with {} bytes, not {len}",
                meta.size.unwrap_or(0)
            )));
        }
        Ok(entry(meta, to.to_string()))
    }

    /// Runs a long folder operation in the background and returns its job id.
    fn spawn_job<F>(&self, what: String, work: F) -> JobId
    where
        F: Future<Output = Result<(), StorageError>> + Send + 'static,
    {
        let id = format!(
            "p{}",
            chance_of_files_core::links::random_bytes::<8>()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        );
        lock(&self.jobs).insert(
            id.clone(),
            JobRecord {
                state: JobState::Running,
                started: time::now(),
                what,
            },
        );
        let jobs = self.jobs.clone();
        let key = id.clone();
        tokio::spawn(async move {
            let state = match work.await {
                Ok(()) => JobState::Done,
                Err(e) => JobState::Failed(e.to_string().chars().take(500).collect()),
            };
            let mut jobs = lock(&jobs);
            if let Some(job) = jobs.get_mut(&key) {
                job.state = state;
            }
            // Keep the last few hundred, finished ones first to go.
            if jobs.len() > 500 {
                let mut done: Vec<(i64, String)> = jobs
                    .iter()
                    .filter(|(_, j)| j.state != JobState::Running)
                    .map(|(k, j)| (j.started, k.clone()))
                    .collect();
                done.sort();
                for (_, k) in done.into_iter().take(100) {
                    jobs.remove(&k);
                }
            }
        });
        JobId(id)
    }

    /// The same backend for a background task: the HTTP client and job table are shared.
    fn handle(&self) -> Self {
        Self {
            http: self.http.clone(),
            api: self.api.clone(),
            token: self.token.clone(),
            loopback: self.loopback,
            eu: self.eu,
            max_listing_bytes: self.max_listing_bytes,
            staging: self.staging.clone(),
            jobs: self.jobs.clone(),
        }
    }

    /// The newest `diffid`, without waiting: where a change feed starts.
    pub async fn diff_head(&self) -> Result<u64, StorageError> {
        let params = [("last", "0".to_owned())];
        let answer: diff::Answer = self.call(Method::Diff, &params, "diff").await?;
        Ok(answer.diffid)
    }

    /// Changes after `diffid`, waiting up to `wait` for the first one. An empty batch means
    /// nothing happened in that time.
    pub async fn diff_after(&self, diffid: u64, wait: Duration) -> Result<DiffBatch, StorageError> {
        let params = [
            ("diffid", diffid.to_string()),
            ("block", "1".to_owned()),
            ("limit", "1000".to_owned()),
        ];
        let answer: diff::Answer = match self.call_with(Method::Diff, &params, "diff", wait).await {
            Ok(answer) => answer,
            // pCloud held the connection with nothing to say.
            Err(StorageError::Backend(why)) if why.contains("timed out") => {
                return Ok(DiffBatch {
                    diffid,
                    events: Vec::new(),
                });
            }
            Err(e) => return Err(e),
        };
        Ok(diff::batch(answer, diffid))
    }
}

impl Storage for PcloudStorage {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            trash_on_delete: true,
            hashes: if self.eu {
                vec![HashKind::Sha1, HashKind::Sha256]
            } else {
                vec![HashKind::Sha1, HashKind::Md5]
            },
            server_dir_move: true,
        }
    }

    async fn list(&self, path: &CheckedPath) -> Result<Vec<Entry>, StorageError> {
        let mut out = Vec::new();
        self.list_each(path, false, &mut |e| out.push(e)).await?;
        Ok(out)
    }

    async fn walk(
        &self,
        root: &CheckedPath,
        exclude: &[CheckedPath],
    ) -> Result<Vec<Entry>, StorageError> {
        let mut out = Vec::new();
        self.walk_each(root, exclude, &mut |e| out.push(e)).await?;
        Ok(out)
    }

    async fn walk_each(
        &self,
        root: &CheckedPath,
        exclude: &[CheckedPath],
        each: &mut (dyn FnMut(Entry) + Send),
    ) -> Result<(), StorageError> {
        let excluded = PathSet::new(exclude.iter().map(CheckedPath::as_str))?;
        if excluded.covers(root.as_str()) {
            return Ok(());
        }
        if excluded.any_below(root.as_str()) {
            return split_walk_each(self, root, exclude, each).await;
        }
        self.walk_whole(root, each).await
    }

    async fn stat(&self, path: &CheckedPath, with_hash: bool) -> Result<Entry, StorageError> {
        if path.is_root() {
            return Ok(Entry {
                path: "/".into(),
                is_dir: true,
                id: Some("d0".into()),
                ..Entry::default()
            });
        }
        let meta = self.stat_meta(path).await?;
        let is_dir = meta.isfolder;
        let mut entry = entry(meta, path.to_string());
        if with_hash && !is_dir {
            entry.hashes = self.hashes(path).await?;
        }
        Ok(entry)
    }

    async fn open(
        &self,
        path: &CheckedPath,
        range: Option<ByteRange>,
    ) -> Result<ByteStream, StorageError> {
        let entry = self.stat(path, false).await?;
        if entry.is_dir {
            return Err(StorageError::IsADirectory(path.to_string()));
        }
        let size = entry.size.unwrap_or(0);
        let range = range.unwrap_or(ByteRange {
            offset: 0,
            length: size,
        });
        if range.length == 0 || range.offset >= size {
            return Ok(chance_of_files_core::stream_of(Bytes::new()));
        }
        let last = range.offset.saturating_add(range.length).min(size) - 1;
        let wanted = last - range.offset + 1;
        let url = self.file_url(path).await?;
        let response = self
            .http
            .get(url)
            .header(RANGE, format!("bytes={}-{last}", range.offset))
            .send()
            .await
            .map_err(|e| transport_error("download", e))?;
        let skip = match response.status() {
            StatusCode::PARTIAL_CONTENT => {
                let content_range = response
                    .headers()
                    .get(CONTENT_RANGE)
                    .and_then(|v| v.to_str().ok())
                    .and_then(parse_content_range);
                match content_range {
                    Some((start, end, _)) if start == range.offset && end >= start => 0,
                    _ => {
                        return Err(StorageError::Backend(format!(
                            "pCloud answered a range read of {path} with a Content-Range that \
                             doesn't match the request"
                        )));
                    }
                }
            }
            StatusCode::OK => range.offset,
            StatusCode::RANGE_NOT_SATISFIABLE => {
                return Ok(chance_of_files_core::stream_of(Bytes::new()));
            }
            StatusCode::NOT_FOUND | StatusCode::GONE => {
                return Err(StorageError::NotFound(path.to_string()));
            }
            status => {
                return Err(StorageError::Backend(format!(
                    "pCloud answered a read of {path} with HTTP {status}"
                )));
            }
        };
        Ok(capped(response.bytes_stream(), skip, wanted))
    }

    async fn health(&self) -> Result<(), StorageError> {
        let _: Value = self
            .call_with(Method::UserInfo, &[], "account", Duration::from_secs(20))
            .await?;
        Ok(())
    }
}

impl StorageWrite for PcloudStorage {
    async fn mkdir(&self, path: &CheckedPath) -> Result<Entry, StorageError> {
        if path.is_root() {
            return self.stat(path, false).await;
        }
        let mut prefix = String::new();
        let mut last = None;
        for segment in path.relative().split('/') {
            prefix.push('/');
            prefix.push_str(segment);
            let answer: MetadataAnswer = self
                .call(
                    Method::CreateFolderIfNotExists,
                    &[("path", prefix.clone())],
                    &prefix,
                )
                .await?;
            last = Some(answer.metadata);
        }
        let meta = last.ok_or_else(|| StorageError::InvalidPath("empty path".into()))?;
        if !meta.isfolder {
            return Err(StorageError::AlreadyExists(path.to_string()));
        }
        Ok(entry(meta, path.to_string()))
    }

    async fn rename(&self, from: &CheckedPath, to: &CheckedPath) -> Result<Done, StorageError> {
        let source = self.stat_meta(from).await?;
        let method = if source.isfolder {
            Method::RenameFolder
        } else {
            Method::RenameFile
        };
        let params = [
            ("path", from.as_str().to_owned()),
            ("topath", to.as_str().to_owned()),
        ];
        let answer: MetadataAnswer = match self.call(method, &params, from.as_str()).await {
            // A file replacing a file (move with overwrite): the old one goes to the trash
            // first, so it stays restorable.
            Err(StorageError::AlreadyExists(_)) if !source.isfolder => {
                let target = self.stat_meta(to).await?;
                if target.isfolder {
                    return Err(StorageError::AlreadyExists(to.to_string()));
                }
                let _: Value = self
                    .call(
                        Method::DeleteFile,
                        &[("path", to.as_str().to_owned())],
                        to.as_str(),
                    )
                    .await?;
                self.call(method, &params, from.as_str()).await?
            }
            other => other?,
        };
        Ok(Done::Now(entry(answer.metadata, to.to_string())))
    }

    async fn copy(&self, from: &CheckedPath, to: &CheckedPath) -> Result<Done, StorageError> {
        let source = self.stat_meta(from).await?;
        if !source.isfolder {
            // Replaces a file at `to`; pCloud keeps the old one as a revision.
            let params = [
                ("path", from.as_str().to_owned()),
                ("topath", to.as_str().to_owned()),
            ];
            let answer: MetadataAnswer =
                self.call(Method::CopyFile, &params, from.as_str()).await?;
            return Ok(Done::Now(entry(answer.metadata, to.to_string())));
        }
        let source_id = source
            .folderid
            .ok_or_else(|| StorageError::Backend(format!("pCloud gave no folder id for {from}")))?;
        let target = self.mkdir(to).await?;
        let target_id = target
            .id
            .as_deref()
            .and_then(|id| id.strip_prefix('d'))
            .map(str::to_owned)
            .ok_or_else(|| StorageError::Backend(format!("pCloud gave no folder id for {to}")))?;
        let this = self.handle();
        let what = format!("copy {from} to {to}");
        let job = self.spawn_job(what, async move {
            let params = [
                ("folderid", source_id.to_string()),
                ("tofolderid", target_id),
                ("copycontentonly", "1".to_owned()),
                ("noover", "1".to_owned()),
            ];
            let _: Value = this
                .call_with(
                    Method::CopyFolder,
                    &params,
                    "copyfolder",
                    Duration::from_secs(6 * 3600),
                )
                .await?;
            Ok(())
        });
        Ok(Done::Job(job))
    }

    async fn trash(&self, path: &CheckedPath) -> Result<Done, StorageError> {
        if path.is_root() {
            return Err(StorageError::Protected("/".into()));
        }
        let meta = self.stat_meta(path).await?;
        let params = [("path", path.as_str().to_owned())];
        if !meta.isfolder {
            let _: Value = self
                .call(Method::DeleteFile, &params, path.as_str())
                .await?;
            return Ok(Done::Now(entry(meta, path.to_string())));
        }
        let this = self.handle();
        let subject = path.to_string();
        let job = self.spawn_job(format!("trash {path}"), async move {
            let _: Value = this
                .call_with(
                    Method::DeleteFolderRecursive,
                    &params,
                    &subject,
                    Duration::from_secs(6 * 3600),
                )
                .await?;
            Ok(())
        });
        Ok(Done::Job(job))
    }

    async fn put_bytes(&self, data: Bytes, to: &CheckedPath) -> Result<Entry, StorageError> {
        let len = data.len() as u64;
        self.upload(reqwest::Body::from(data), len, to).await
    }

    async fn put_local(&self, local: &Path, to: &CheckedPath) -> Result<Entry, StorageError> {
        let staging = self.staging()?;
        // Only files directly in the staging folder: the source is never a caller's choice.
        if local.parent() != Some(staging) || local.file_name().is_none() {
            return Err(StorageError::InvalidPath(
                "uploads come only from the staging folder".into(),
            ));
        }
        let file = tokio::fs::File::open(local)
            .await
            .map_err(|e| StorageError::Backend(format!("can't open the staging file: {e}")))?;
        let len = file
            .metadata()
            .await
            .map_err(|e| StorageError::Backend(format!("can't stat the staging file: {e}")))?
            .len();
        let stream = tokio_util::io::ReaderStream::with_capacity(file, 256 * 1024);
        self.upload(reqwest::Body::wrap_stream(stream), len, to)
            .await
    }

    async fn job(&self, id: &JobId) -> Result<JobInfo, StorageError> {
        let jobs = lock(&self.jobs);
        Ok(match jobs.get(&id.0) {
            Some(job) => JobInfo {
                state: job.state.clone(),
                started: Some(job.started),
                progress: (job.state == JobState::Running).then(|| job.what.clone()),
            },
            None => JobInfo {
                state: JobState::Lost,
                started: None,
                progress: None,
            },
        })
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// An HTTP client with rustls (ring) and the Mozilla roots, so the scratch image needs no
/// certificate files.
fn client() -> Result<reqwest::Client, String> {
    let roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| format!("TLS setup: {e}"))?
    .with_root_certificates(roots)
    .with_no_client_auth();
    reqwest::Client::builder()
        .tls_backend_preconfigured(tls)
        .connect_timeout(Duration::from_secs(10))
        .user_agent(concat!("chance-of-files/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|e| format!("HTTP client: {e}"))
}

/// The token itself, or the `access_token` inside an rclone token (`{"access_token":...}`),
/// so the Secret an rclone deployment already has keeps working.
fn access_token(text: &str) -> Result<String, String> {
    let text = text.trim();
    if text.starts_with('{') {
        #[derive(Deserialize)]
        struct RcloneToken {
            access_token: String,
        }
        let parsed: RcloneToken = serde_json::from_str(text)
            .map_err(|_| "PCLOUD_TOKEN looks like JSON but has no access_token".to_owned())?;
        return Ok(parsed.access_token.trim().to_owned());
    }
    Ok(text.to_owned())
}

fn is_pcloud_host(host: &str) -> bool {
    host == "pcloud.com" || host.ends_with(".pcloud.com")
}

fn is_loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

fn join(parent: &str, name: &str) -> String {
    if parent == "/" {
        format!("/{name}")
    } else {
        format!("{parent}/{name}")
    }
}

/// `/a/b/c.txt` as (`/a/b`, `c.txt`); `/c.txt` as (`/`, `c.txt`).
fn split_parent(path: &str) -> Option<(&str, &str)> {
    let (parent, name) = path.rsplit_once('/')?;
    if name.is_empty() {
        return None;
    }
    Some((if parent.is_empty() { "/" } else { parent }, name))
}

/// pCloud's metadata object, with only what the core uses.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct Meta {
    #[serde(default)]
    pub(crate) name: String,
    #[serde(default)]
    pub(crate) isfolder: bool,
    #[serde(default)]
    pub(crate) isdeleted: bool,
    pub(crate) folderid: Option<u64>,
    pub(crate) fileid: Option<u64>,
    pub(crate) parentfolderid: Option<u64>,
    pub(crate) size: Option<u64>,
    pub(crate) modified: Option<Stamp>,
    pub(crate) contenttype: Option<String>,
    #[serde(default)]
    pub(crate) contents: Vec<Meta>,
}

/// A time as pCloud sends it: Unix seconds with `timeformat=timestamp`, else RFC 2822.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(crate) enum Stamp {
    Seconds(i64),
    Text(String),
}

impl Stamp {
    fn seconds(&self) -> Option<i64> {
        match self {
            Self::Seconds(s) => Some(*s),
            Self::Text(t) => parse_rfc2822(t),
        }
    }
}

#[derive(Debug, Deserialize)]
struct MetadataAnswer {
    metadata: Meta,
}

#[derive(Debug, Deserialize)]
struct UploadAnswer {
    #[serde(default)]
    metadata: Vec<Meta>,
}

#[derive(Debug, Deserialize)]
struct Checksums {
    sha1: Option<String>,
    md5: Option<String>,
    sha256: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FileLink {
    #[serde(default)]
    hosts: Vec<String>,
    #[serde(default)]
    path: String,
}

fn entry(meta: Meta, path: String) -> Entry {
    let id = if meta.isfolder {
        meta.folderid.map(|id| format!("d{id}"))
    } else {
        meta.fileid.map(|id| format!("f{id}"))
    };
    let name = if meta.name.is_empty() {
        path.rsplit('/').next().unwrap_or("").to_owned()
    } else {
        meta.name
    };
    Entry {
        name,
        path,
        is_dir: meta.isfolder,
        size: if meta.isfolder { None } else { meta.size },
        modified: meta
            .modified
            .as_ref()
            .and_then(Stamp::seconds)
            .map(time::rfc3339),
        content_type: meta.contenttype.filter(|c| !meta.isfolder && !c.is_empty()),
        id,
        hashes: Vec::new(),
    }
}

/// `Thu, 21 Mar 2013 18:31:46 +0000` as Unix seconds.
fn parse_rfc2822(text: &str) -> Option<i64> {
    let text = text.trim();
    let text = text.split_once(", ").map_or(text, |(_, rest)| rest);
    let mut parts = text.split_whitespace();
    let day: u32 = parts.next()?.parse().ok()?;
    let month = match parts.next()?.to_ascii_lowercase().as_str() {
        "jan" => 1,
        "feb" => 2,
        "mar" => 3,
        "apr" => 4,
        "may" => 5,
        "jun" => 6,
        "jul" => 7,
        "aug" => 8,
        "sep" => 9,
        "oct" => 10,
        "nov" => 11,
        "dec" => 12,
        _ => return None,
    };
    let year: i32 = parts.next()?.parse().ok()?;
    let clock = parts.next()?;
    let zone = parts.next().unwrap_or("+0000");
    let offset = match zone {
        "GMT" | "UT" | "UTC" | "Z" => "+00:00".to_owned(),
        z if z.len() == 5 && (z.starts_with('+') || z.starts_with('-')) => {
            format!("{}:{}", &z[..3], &z[3..])
        }
        _ => return None,
    };
    time::parse_rfc3339(&format!("{year:04}-{month:02}-{day:02}T{clock}{offset}"))
}

/// The error pCloud reports in an answer, mapped onto [`StorageError`].
fn api_error(method: Method, code: i64, message: &str, subject: &str) -> StorageError {
    let message: String = message.chars().take(300).collect();
    match code {
        // Directory or file doesn't exist; a component of the parent doesn't.
        2002 | 2005 | 2009 | 2055 => StorageError::NotFound(subject.to_owned()),
        2004 => StorageError::AlreadyExists(subject.to_owned()),
        2001 | 2010 => StorageError::InvalidPath(format!("{subject}: {message}")),
        2003 => StorageError::PermissionDenied(subject.to_owned()),
        2006 | 2007 if method == Method::Stat => StorageError::IsADirectory(subject.to_owned()),
        1000 | 2000 | 2094 | 2095 => StorageError::Backend(format!(
            "pCloud refused the access token ({code} {message}); make a new one with \
             scripts/pcloud-token.sh"
        )),
        _ => StorageError::Backend(format!("pCloud {}: {code} {message}", method.name())),
    }
}

fn parse_answer<T: DeserializeOwned>(
    method: Method,
    body: &[u8],
    subject: &str,
) -> Result<T, StorageError> {
    #[derive(Deserialize)]
    struct Status {
        result: i64,
        #[serde(default)]
        error: String,
    }
    // The status first, cheaply: an error answer has none of T's fields.
    let status: Status = serde_json::from_slice(body).map_err(|e| {
        StorageError::Backend(format!(
            "pCloud {} answered something that isn't its JSON: {e}",
            method.name()
        ))
    })?;
    if status.result != 0 {
        return Err(api_error(method, status.result, &status.error, subject));
    }
    let mut de = serde_json::Deserializer::from_slice(body);
    // Folder trees nest deeper than serde_json's default limit allows for a deep drive; the
    // listing is pCloud's, over TLS, and bounded by max_listing_bytes.
    de.disable_recursion_limit();
    let value = T::deserialize(&mut de).map_err(|e| {
        StorageError::Backend(format!(
            "pCloud {} answered unexpected JSON: {e}",
            method.name()
        ))
    })?;
    Ok(value)
}

async fn read_body(
    response: reqwest::Response,
    cap: u64,
    method: Method,
    subject: &str,
) -> Result<Vec<u8>, StorageError> {
    if response.content_length().is_some_and(|n| n > cap) {
        return Err(too_big(subject, cap));
    }
    let mut out = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| transport_error(method.name(), e))?;
        if out.len() as u64 + chunk.len() as u64 > cap {
            return Err(too_big(subject, cap));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn too_big(subject: &str, cap: u64) -> StorageError {
    StorageError::TooManyEntries(format!(
        "pCloud's listing of {subject} is over {cap} bytes (limits.max_listing_bytes)"
    ))
}

/// At most `take` bytes of `body` after skipping `skip`.
fn capped<S>(body: S, skip: u64, take: u64) -> ByteStream
where
    S: futures_util::Stream<Item = reqwest::Result<Bytes>> + Send + 'static,
{
    let state = (Box::pin(body), skip, take);
    Box::pin(futures_util::stream::unfold(
        state,
        |(mut body, mut skip, mut take)| async move {
            loop {
                if take == 0 {
                    return None;
                }
                let mut chunk = match body.next().await? {
                    Ok(chunk) => chunk,
                    Err(e) => {
                        return Some((Err(transport_error("download", e)), (body, 0, 0)));
                    }
                };
                if skip > 0 {
                    let drop = skip.min(chunk.len() as u64);
                    skip -= drop;
                    chunk = chunk.slice(drop as usize..);
                }
                if chunk.is_empty() {
                    continue;
                }
                let keep = take.min(chunk.len() as u64);
                take -= keep;
                return Some((Ok(chunk.slice(..keep as usize)), (body, skip, take)));
            }
        },
    ))
}

/// `bytes 10-19/100` as (10, 19, Some(100)).
fn parse_content_range(value: &str) -> Option<(u64, u64, Option<u64>)> {
    let rest = value.trim().strip_prefix("bytes ")?;
    let (span, total) = rest.split_once('/')?;
    let (start, end) = span.split_once('-')?;
    let total = match total.trim() {
        "*" => None,
        n => Some(n.parse().ok()?),
    };
    Some((start.trim().parse().ok()?, end.trim().parse().ok()?, total))
}

/// A connection-level failure, without the URL (it can carry the token).
fn transport_error(what: &str, err: reqwest::Error) -> StorageError {
    let err = err.without_url();
    let kind = if err.is_connect() {
        "can't connect to pCloud"
    } else if err.is_timeout() {
        "pCloud timed out"
    } else {
        "pCloud connection failed"
    };
    StorageError::Backend(format!("{kind} ({what}): {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc2822() {
        assert_eq!(
            parse_rfc2822("Thu, 21 Mar 2013 18:31:46 +0000"),
            time::parse_rfc3339("2013-03-21T18:31:46Z")
        );
        assert_eq!(
            parse_rfc2822("Thu, 21 Mar 2013 20:31:46 +0200"),
            time::parse_rfc3339("2013-03-21T18:31:46Z")
        );
        assert_eq!(parse_rfc2822("nonsense"), None);
    }

    #[test]
    fn parents() {
        assert_eq!(split_parent("/a/b.txt"), Some(("/a", "b.txt")));
        assert_eq!(split_parent("/b.txt"), Some(("/", "b.txt")));
        assert_eq!(split_parent("/"), None);
    }

    #[test]
    fn hosts() {
        assert!(is_pcloud_host("p-def3.pcloud.com"));
        assert!(is_pcloud_host("eapi.pcloud.com"));
        assert!(!is_pcloud_host("pcloud.com.evil.example"));
        assert!(!is_pcloud_host("evilpcloud.com"));
    }

    #[test]
    fn config_checks() {
        let ok = |api: &str| {
            PcloudStorage::new(PcloudConfig {
                api: api.into(),
                token: "tok".into(),
                max_listing_bytes: 1000,
                staging: None,
            })
        };
        assert!(ok("api.pcloud.com").is_ok());
        assert!(ok("https://eapi.pcloud.com").unwrap().eu);
        assert!(ok("http://api.pcloud.com").is_err());
        assert!(ok("https://example.com").is_err());
        assert!(ok("http://127.0.0.1:9999").is_ok());
        let debug = format!("{:?}", ok("api.pcloud.com").unwrap());
        assert!(!debug.contains("tok\""), "{debug}");
    }

    #[test]
    fn rclone_tokens_work() {
        assert_eq!(
            access_token(
                r#"{"access_token":"abc","token_type":"bearer","expiry":"0001-01-01T00:00:00Z"}"#
            )
            .unwrap(),
            "abc"
        );
        assert_eq!(access_token(" abc\n").unwrap(), "abc");
        assert!(access_token("{}").is_err());
    }

    #[test]
    fn errors() {
        assert!(matches!(
            api_error(Method::Stat, 2009, "File not found.", "/x"),
            StorageError::NotFound(_)
        ));
        assert!(matches!(
            api_error(Method::CopyFile, 2004, "exists", "/x"),
            StorageError::AlreadyExists(_)
        ));
        let token = api_error(
            Method::ListFolder,
            2094,
            "Invalid 'access_token' provided.",
            "/",
        );
        assert!(token.to_string().contains("pcloud-token"), "{token}");
    }

    #[test]
    fn deep_trees_parse() {
        let mut json = String::from(r#"{"result":0,"metadata":"#);
        for i in 0..300 {
            json.push_str(&format!(
                r#"{{"name":"d{i}","isfolder":true,"folderid":{i},"contents":["#
            ));
        }
        for _ in 0..300 {
            json.push_str("]}");
        }
        json.push('}');
        let answer: MetadataAnswer =
            parse_answer(Method::ListFolder, json.as_bytes(), "/").unwrap();
        assert_eq!(answer.metadata.name, "d0");
    }
}
