//! The storage backend the server was configured with, as one type: rclone's remote-control
//! API or pCloud's own API. Every call is passed through unchanged.

use std::path::Path;

use bytes::Bytes;
use chance_of_files_core::{
    ByteRange, ByteStream, Capabilities, CheckedPath, Done, Entry, JobId, JobInfo, Storage,
    StorageError, StorageWrite,
};
use chance_of_files_pcloud::PcloudStorage;
use chance_of_files_rclone::RcloneStorage;

#[derive(Debug)]
pub enum AnyStorage {
    Rclone(RcloneStorage),
    Pcloud(PcloudStorage),
}

impl AnyStorage {
    /// What to call it in logs: `pcloud:` or `api.pcloud.com`.
    pub fn describe(&self) -> String {
        match self {
            Self::Rclone(s) => s.fs().to_owned(),
            Self::Pcloud(s) => s.host().to_owned(),
        }
    }

    /// Waits for the backend to answer once. rclone is asked what the remote supports; pCloud
    /// is asked who the token belongs to.
    pub async fn ready(&self) -> Result<Capabilities, StorageError> {
        match self {
            Self::Rclone(s) => s.load_capabilities().await,
            Self::Pcloud(s) => s.health().await.map(|()| s.capabilities()),
        }
    }

    pub fn pcloud(&self) -> Option<&PcloudStorage> {
        match self {
            Self::Pcloud(s) => Some(s),
            Self::Rclone(_) => None,
        }
    }
}

macro_rules! each {
    ($self:ident, $s:ident => $call:expr) => {
        match $self {
            AnyStorage::Rclone($s) => $call,
            AnyStorage::Pcloud($s) => $call,
        }
    };
}

impl Storage for AnyStorage {
    fn capabilities(&self) -> Capabilities {
        each!(self, s => s.capabilities())
    }

    async fn list(&self, path: &CheckedPath) -> Result<Vec<Entry>, StorageError> {
        each!(self, s => s.list(path).await)
    }

    async fn walk(
        &self,
        root: &CheckedPath,
        exclude: &[CheckedPath],
    ) -> Result<Vec<Entry>, StorageError> {
        each!(self, s => s.walk(root, exclude).await)
    }

    async fn walk_each(
        &self,
        root: &CheckedPath,
        exclude: &[CheckedPath],
        each: &mut (dyn FnMut(Entry) + Send),
    ) -> Result<(), StorageError> {
        each!(self, s => s.walk_each(root, exclude, each).await)
    }

    async fn stat(&self, path: &CheckedPath, with_hash: bool) -> Result<Entry, StorageError> {
        each!(self, s => s.stat(path, with_hash).await)
    }

    async fn open(
        &self,
        path: &CheckedPath,
        range: Option<ByteRange>,
    ) -> Result<ByteStream, StorageError> {
        each!(self, s => s.open(path, range).await)
    }

    async fn health(&self) -> Result<(), StorageError> {
        each!(self, s => s.health().await)
    }
}

impl StorageWrite for AnyStorage {
    async fn mkdir(&self, path: &CheckedPath) -> Result<Entry, StorageError> {
        each!(self, s => s.mkdir(path).await)
    }
    async fn rename(&self, from: &CheckedPath, to: &CheckedPath) -> Result<Done, StorageError> {
        each!(self, s => s.rename(from, to).await)
    }
    async fn copy(&self, from: &CheckedPath, to: &CheckedPath) -> Result<Done, StorageError> {
        each!(self, s => s.copy(from, to).await)
    }
    async fn trash(&self, path: &CheckedPath) -> Result<Done, StorageError> {
        each!(self, s => s.trash(path).await)
    }
    async fn put_bytes(&self, data: Bytes, to: &CheckedPath) -> Result<Entry, StorageError> {
        each!(self, s => s.put_bytes(data, to).await)
    }
    async fn put_local(&self, local: &Path, to: &CheckedPath) -> Result<Entry, StorageError> {
        each!(self, s => s.put_local(local, to).await)
    }
    async fn job(&self, id: &JobId) -> Result<JobInfo, StorageError> {
        each!(self, s => s.job(id).await)
    }
}
