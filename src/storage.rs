use std::{
    collections::HashSet,
    fmt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use backblaze::{
    Client, ClientOptions, UploadFile, UploadOptions,
    files::{FileEntry, FileVersion, FilesClient, ListOptions, download::DownloadOptions},
    types::{BucketId, BucketName, ContentSha1, Sha1Digest},
};
use bytes::Bytes;
use futures_util::{TryStreamExt, pin_mut};
use serde::{Deserialize, Serialize};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use tokio::{fs::File, io::AsyncReadExt};

use crate::{Config, Layout, Limits, MANIFEST_NAME, validate_file_name};

#[cfg(test)]
#[path = "storage_tests.rs"]
mod tests;

const USER_AGENT: &str = "b2ai-rust-high-throughput-transfer";
const MAX_FILES: usize = 256;
const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;
const DEMO_ROOT_METADATA: &str = "weight_transfer_demo_root";
const SHA256_METADATA: &str = "sha256";

#[derive(Debug)]
pub struct TransferError {
    message: String,
    code: u8,
}

impl TransferError {
    pub fn exit_code(&self) -> u8 {
        self.code
    }

    pub(crate) fn input(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: 2,
        }
    }

    pub(crate) fn local(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: 4,
        }
    }

    pub(crate) fn integrity(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: 5,
        }
    }

    fn sdk(step: &str, layout: &Layout, error: backblaze::Error) -> Self {
        if matches!(error.status(), Some(401 | 403)) {
            return Self {
                message: format!(
                    "AccessDenied for {} during {step}. Check the key and prefix in docs/setup-b2.md#if-it-does-not-work",
                    layout.root()
                ),
                code: 3,
            };
        }
        if error.kind() == backblaze::ErrorKind::ChecksumMismatch {
            return Self::integrity(format!(
                "{step} failed its checksum. Check that the source is unchanged and retry"
            ));
        }
        let message = match error.status() {
            Some(status) => {
                format!("{step} failed (B2 HTTP {status}). Check the bucket and prefix, then retry")
            }
            None => format!("{step} failed. Check your connection and retry with the same prefix"),
        };
        Self { message, code: 1 }
    }
}

impl fmt::Display for TransferError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}
impl std::error::Error for TransferError {}

type Result<T> = std::result::Result<T, TransferError>;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WeightFile {
    pub name: String,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub schema: u32,
    pub files: Vec<WeightFile>,
}

impl Manifest {
    fn validate(&self, limits: Limits) -> Result<()> {
        if self.schema != 1 || self.files.is_empty() || self.files.len() > MAX_FILES {
            return Err(TransferError::integrity(
                "Invalid weight manifest schema or file count",
            ));
        }
        let mut names = HashSet::new();
        for file in &self.files {
            if validate_file_name(&file.name).is_err()
                || !names.insert(file.name.to_ascii_lowercase())
                || file.sha256.len() != 64
                || !file
                    .sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                || file.bytes.div_ceil(limits.chunk_bytes()) > 10_000
                || file.bytes == 0
            {
                return Err(TransferError::integrity(
                    "Invalid name, size, or SHA-256 in the weight manifest. Check the manifest and chunk size",
                ));
            }
        }
        Ok(())
    }
}

pub struct Transfer {
    pub(crate) layout: Layout,
    pub(crate) limits: Limits,
    pub(crate) files: FilesClient,
    pub(crate) bucket: BucketName,
    bucket_id: BucketId,
    pub(crate) region: String,
}

impl Transfer {
    pub async fn connect(config: Config, layout: Layout, limits: Limits) -> Result<Self> {
        let options = ClientOptions::new().connect_timeout(Duration::from_secs(10));
        Self::connect_with_options(config, layout, limits, options).await
    }

    async fn connect_with_options(
        config: Config,
        layout: Layout,
        limits: Limits,
        options: ClientOptions,
    ) -> Result<Self> {
        eprintln!("Authorizing B2 for {}", layout.root());
        let client = Client::new(
            config.key_id,
            config.key,
            options.with_user_agent_suffix(USER_AGENT),
        )
        .await
        .map_err(|error| TransferError::sdk("authorization", &layout, error))?;
        let bucket = client
            .buckets()
            .get(config.bucket.as_str())
            .await
            .map_err(|error| TransferError::sdk("bucket lookup", &layout, error))?;
        Ok(Self {
            layout,
            limits,
            files: client.files(),
            bucket: config.bucket,
            bucket_id: bucket.bucket_id,
            region: config.region,
        })
    }

    pub(crate) fn key(&self, name: &str) -> String {
        format!("{}{name}", self.layout.weights())
    }

    pub(crate) fn sdk_error(&self, step: &str, error: backblaze::Error) -> TransferError {
        TransferError::sdk(step, &self.layout, error)
    }

    pub(crate) async fn current(&self, key: &str) -> Result<Option<FileVersion>> {
        let entries = self
            .files
            .list_names(
                &self.bucket_id,
                ListOptions::default().with_prefix(key).with_page_size(1),
            )
            .map_err(|error| self.sdk_error("scoped file listing", error))?;
        pin_mut!(entries);
        match entries
            .try_next()
            .await
            .map_err(|error| self.sdk_error("scoped file listing", error))?
        {
            Some(FileEntry::File(version)) if version.file_name == key => Ok(Some(version)),
            _ => Ok(None),
        }
    }

    pub async fn read_manifest(&self) -> Result<Manifest> {
        let key = self.key(MANIFEST_NAME);
        let version = self.current(&key).await?.ok_or_else(|| {
            TransferError::input(
                "Manifest is missing. Complete push for the same prefix, model and version",
            )
        })?;
        if version.content_length > MAX_MANIFEST_BYTES {
            return Err(TransferError::integrity("Weight manifest exceeds 1 MiB"));
        }
        let reader = self
            .files
            .download_content(&self.bucket, &key, DownloadOptions::default())
            .await
            .map_err(|error| self.sdk_error("manifest download", error))?;
        if reader.metadata().file_id.as_ref() != Some(&version.file_id) {
            return Err(TransferError::integrity(
                "B2 manifest changed during listing. Retry the pull",
            ));
        }
        let mut bytes = Vec::new();
        reader
            .take(MAX_MANIFEST_BYTES + 1)
            .read_to_end(&mut bytes)
            .await
            .map_err(|_| {
                TransferError::integrity("Could not read an intact B2 manifest. Retry the pull")
            })?;
        if bytes.len() as u64 != version.content_length {
            return Err(TransferError::integrity(
                "B2 manifest length changed. Retry the pull",
            ));
        }
        let manifest: Manifest = serde_json::from_slice(&bytes)
            .map_err(|_| TransferError::integrity("B2 manifest is invalid JSON"))?;
        manifest.validate(self.limits)?;
        Ok(manifest)
    }

    pub(crate) fn demo_upload_options(&self) -> UploadOptions {
        UploadOptions::default().with_file_info(DEMO_ROOT_METADATA, self.layout.root())
    }

    pub(crate) async fn upload_json(
        &self,
        key: &str,
        value: &impl Serialize,
        options: UploadOptions,
    ) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(value)
            .map_err(|_| TransferError::local("Could not encode transfer JSON"))?;
        self.files
            .upload(
                &self.bucket_id,
                key,
                Bytes::from(bytes),
                options.with_content_type("application/json"),
            )
            .await
            .map_err(|error| self.sdk_error("JSON upload", error))?;
        Ok(())
    }

    /// Remove versions uploaded by demo from the three known demo keys under this root.
    pub async fn clean_demo(&self) -> Result<()> {
        if self.layout.weights() != format!("{}weights/demo/v1/", self.layout.root()) {
            return Err(TransferError::input(
                "Use the demo model and version for cleanup",
            ));
        }
        for name in ["transfer-reports/local.json", MANIFEST_NAME, "weight.bin"] {
            let key = self.key(name);
            eprintln!("Checking demo versions for {key}");
            let entries = self
                .files
                .list_versions(&self.bucket_id, ListOptions::default().with_prefix(&key))
                .map_err(|error| self.sdk_error("demo version listing", error))?;
            pin_mut!(entries);
            let mut versions = Vec::new();
            while let Some(entry) = entries
                .try_next()
                .await
                .map_err(|error| self.sdk_error("demo version listing", error))?
            {
                if let FileEntry::File(version) = entry
                    && version.file_name == key
                    && version
                        .file_info
                        .get(DEMO_ROOT_METADATA)
                        .map(String::as_str)
                        == Some(self.layout.root())
                {
                    versions.push(version.file_id);
                }
            }
            for version in versions {
                self.files
                    .delete_version(&version, &key, Default::default())
                    .await
                    .map_err(|error| self.sdk_error("demo cleanup", error))?;
                println!("Removed demo version of {key}");
            }
        }
        Ok(())
    }

    pub async fn push(&self, paths: &[PathBuf]) -> Result<Manifest> {
        self.push_with_options(paths, UploadOptions::default())
            .await
    }

    pub(crate) async fn push_with_options(
        &self,
        paths: &[PathBuf],
        upload_defaults: UploadOptions,
    ) -> Result<Manifest> {
        let mut names = HashSet::new();
        let mut sources = Vec::new();
        if paths.is_empty() || paths.len() > MAX_FILES {
            return Err(TransferError::input("Push requires 1 to 256 weight files"));
        }
        for path in paths {
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("");
            validate_file_name(name).map_err(TransferError::input)?;
            if !names.insert(name.to_ascii_lowercase()) {
                return Err(TransferError::input("Give the weight files distinct names"));
            }
            let metadata = tokio::fs::metadata(path).await.map_err(|_| {
                TransferError::local(format!(
                    "Cannot read {name}. Check its path and permissions"
                ))
            })?;
            if !metadata.is_file()
                || metadata.len() == 0
                || metadata.len().div_ceil(self.limits.chunk_bytes()) > 10_000
            {
                return Err(TransferError::input(
                    "Use nonempty regular files with at most 10,000 parts each",
                ));
            }
            sources.push((name, path, metadata.len()));
        }
        sources.sort_unstable_by_key(|source| source.0);
        let started = Instant::now();
        let mut manifest = Manifest {
            schema: 1,
            files: Vec::with_capacity(sources.len()),
        };
        let mut sha1_digests = Vec::with_capacity(sources.len());
        for (name, path, bytes) in &sources {
            eprintln!("Hashing {name} ({bytes} bytes)");
            let (actual, sha256, sha1) = hash_file(path).await?;
            if actual != *bytes {
                return Err(TransferError::integrity(
                    "Source size changed during hashing. Retry with a stable input file",
                ));
            }
            manifest.files.push(WeightFile {
                name: (*name).to_owned(),
                bytes: *bytes,
                sha256,
            });
            sha1_digests.push(sha1);
        }

        let manifest_key = self.key(MANIFEST_NAME);
        if self.current(&manifest_key).await?.is_some() && self.read_manifest().await? != manifest {
            return Err(TransferError::input(
                "This model version already has a different manifest. Choose a new version",
            ));
        }

        let mut transferred = 0_u64;
        for (index, ((_, path, _), (entry, sha1))) in sources
            .iter()
            .zip(manifest.files.iter().zip(sha1_digests))
            .enumerate()
        {
            let key = self.key(&entry.name);
            if let Some(previous) = self.current(&key).await? {
                if !matches_weight(&previous, entry) {
                    return Err(TransferError::integrity(
                        "An object already exists with different weight metadata. Choose a new version",
                    ));
                }
                eprintln!(
                    "Found existing matching weight {} of {}",
                    index + 1,
                    sources.len()
                );
                continue;
            }
            eprintln!(
                "Uploading {} of {} ({} bytes, up to {} parts in flight)",
                index + 1,
                sources.len(),
                entry.bytes,
                self.limits.workers()
            );
            let last_report = AtomicU64::new(0);
            let options = upload_defaults
                .clone()
                .with_part_size(self.limits.chunk_bytes())
                .with_concurrency(self.limits.workers())
                .with_whole_file_sha1(sha1)
                .with_resume(true)
                .with_file_info(SHA256_METADATA, &entry.sha256)
                .with_progress(move |done, total| {
                    let Some(total) = total else { return };
                    let bucket = (done.saturating_mul(10) / total.max(1)).min(10);
                    if bucket > last_report.fetch_max(bucket, Ordering::Relaxed) {
                        eprintln!("Upload progress {done} of {total} bytes");
                    }
                });
            let body = UploadFile::open(path).await.map_err(|_| {
                TransferError::local(
                    "Could not reopen the source file. Check its path and permissions",
                )
            })?;
            let upload = self
                .files
                .upload(&self.bucket_id, &key, body, options)
                .await
                .map_err(|error| self.sdk_error("weight upload", error))?;
            let version = upload.version();
            let hash_matches = match version.content_sha1 {
                ContentSha1::Digest(actual) => actual == sha1,
                ContentSha1::None => version
                    .file_info
                    .get("large_file_sha1")
                    .is_some_and(|expected| *expected == sha1.to_string()),
                _ => false,
            };
            if !matches_weight(version, entry) || !hash_matches {
                return Err(TransferError::integrity(
                    "B2 upload metadata did not match the input. Keep the source stable and inspect the version",
                ));
            }
            transferred += entry.bytes;
        }
        let peak = self.limits.check_memory()?;
        if self.current(&manifest_key).await?.is_none() {
            self.upload_json(&manifest_key, &manifest, upload_defaults)
                .await?;
        }
        println!(
            "Published {manifest_key} with {} file(s)",
            manifest.files.len()
        );
        println!(
            "Push throughput {:.2} Mbit/s over {:.2} s ({} bytes in files uploaded in this command)",
            mbps(transferred, started.elapsed()),
            started.elapsed().as_secs_f64(),
            transferred
        );
        println!(
            "Push peak RSS {peak} bytes (budget {} bytes)",
            self.limits.memory_bytes()
        );
        Ok(manifest)
    }
}

pub(crate) fn matches_weight(version: &FileVersion, entry: &WeightFile) -> bool {
    version.content_length == entry.bytes
        && version.file_info.get(SHA256_METADATA) == Some(&entry.sha256)
}

pub(crate) fn mbps(bytes: u64, elapsed: Duration) -> f64 {
    bytes as f64 * 8.0 / elapsed.as_secs_f64().max(1e-9) / 1_000_000.0
}

pub(crate) async fn hash_file(path: &Path) -> Result<(u64, String, Sha1Digest)> {
    let mut file = File::open(path)
        .await
        .map_err(|_| TransferError::local("Could not open local weight file"))?;
    let mut buffer = vec![0; 128 * 1024];
    let mut sha1 = Sha1::new();
    let mut sha256 = Sha256::new();
    let mut bytes = 0;
    loop {
        let count = file
            .read(&mut buffer)
            .await
            .map_err(|_| TransferError::local("Could not read local weight file"))?;
        if count == 0 {
            break;
        }
        sha1.update(&buffer[..count]);
        sha256.update(&buffer[..count]);
        bytes += count as u64;
    }
    Ok((
        bytes,
        format!("{:x}", sha256.finalize()),
        Sha1Digest(sha1.finalize().into()),
    ))
}
