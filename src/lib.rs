//! Parallel transfer of model weights through the native Backblaze B2 SDK.

use std::{
    collections::HashMap,
    env, io,
    time::{SystemTime, UNIX_EPOCH},
};

use backblaze::types::BucketName;

mod staging;
mod storage;
pub use staging::TransferReport;
pub use storage::{Manifest, Transfer, TransferError, WeightFile};

const MIB: u64 = 1024 * 1024;
const RUNTIME_RESERVE: u64 = 64 * MIB;
const MANIFEST_NAME: &str = "manifest.json";

/// Native B2 settings. Credentials are kept out of formatted errors and logs.
pub struct Config {
    key_id: String,
    key: String,
    bucket: BucketName,
    region: String,
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let file: HashMap<String, String> = match dotenvy::from_path_iter(".env") {
            Ok(iter) => iter
                .collect::<Result<_, _>>()
                .map_err(|_| "Read .env and fix its syntax using .env.example")?,
            Err(dotenvy::Error::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                HashMap::new()
            }
            Err(_) => return Err("Could not read .env. Check its permissions".into()),
        };
        let required = |name: &str| {
            env::var(name)
                .ok()
                .or_else(|| file.get(name).cloned())
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    format!(
                        "Missing {name}. Set it in your environment or .env. See docs/setup-b2.md"
                    )
                })
        };
        let key_id = required("B2_APPLICATION_KEY_ID")?;
        let key = required("B2_APPLICATION_KEY")?;
        let bucket = BucketName::new(required("B2_BUCKET_NAME")?)
            .map_err(|_| "Check B2_BUCKET_NAME in your B2 settings")?;
        let region = required("B2_REGION")?;
        validate_segment(&region).map_err(|_| "Check B2_REGION in your B2 settings")?;
        Ok(Self {
            key_id,
            key,
            bucket,
            region,
        })
    }
}

/// A version of a model under a single B2 key prefix.
#[derive(Clone, Debug)]
pub struct Layout {
    root: String,
    weights: String,
}

impl Layout {
    pub fn new(prefix: &str, model: &str, version: &str) -> Result<Self, &'static str> {
        let prefix = prefix.strip_suffix('/').unwrap_or(prefix);
        if prefix.len() > 480
            || prefix
                .split('/')
                .any(|part| validate_segment(part).is_err())
        {
            return Err("invalid prefix: use slash-separated names without dot segments");
        }
        validate_segment(model)?;
        validate_segment(version)?;
        Ok(Self {
            root: format!("{prefix}/"),
            weights: format!("{prefix}/weights/{model}/{version}/"),
        })
    }

    pub fn root(&self) -> &str {
        &self.root
    }

    pub fn weights(&self) -> &str {
        &self.weights
    }
}

pub fn validate_segment(name: &str) -> Result<(), &'static str> {
    if name.len() > 96
        || !name
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
    {
        return Err(
            "invalid name: use 1 to 96 letters, digits, dots, underscores or hyphens, starting with a letter or digit",
        );
    }
    Ok(())
}

pub fn validate_file_name(name: &str) -> Result<(), &'static str> {
    validate_segment(name)?;
    if name.eq_ignore_ascii_case(MANIFEST_NAME) || name.eq_ignore_ascii_case("transfer-reports") {
        return Err("reserved file name: choose a different weight shard name");
    }
    Ok(())
}

/// Return a timestamped root for a new upload or demo.
pub fn fresh_prefix() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    format!("b2-rust-high-throughput-transfer/{}/", now.as_nanos())
}

pub fn validate_ceiling(mbps: f64) -> Result<(), &'static str> {
    if !mbps.is_finite() || mbps <= 0.0 {
        return Err("network ceiling must be a positive, finite Mbit/s value");
    }
    Ok(())
}

/// Peak resident memory of this process in bytes on Linux and macOS.
pub fn peak_rss_bytes() -> Result<u64, TransferError> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // getrusage initializes the structure on success. Linux reports KiB, macOS bytes.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        return Err(TransferError::local(
            "Could not measure peak process memory",
        ));
    }
    let peak = unsafe { usage.assume_init() }.ru_maxrss as u64;
    #[cfg(target_os = "linux")]
    let peak = peak * 1024;
    Ok(peak)
}

/// Both transfer paths share this budget and parallelism limit.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    memory_bytes: u64,
    chunk_bytes: u64,
    workers: usize,
}

impl Limits {
    pub fn new(memory_mib: u64, chunk_mib: u64, jobs: usize) -> Result<Self, &'static str> {
        if !(5..=128).contains(&chunk_mib) || !(1..=32).contains(&jobs) || memory_mib > 4096 {
            return Err("use 5 to 128 MiB per chunk, 1 to 32 jobs and at most 4096 MiB of memory");
        }
        let memory_bytes = memory_mib * MIB;
        let chunk_bytes = chunk_mib * MIB;
        // Two part-sized buffers per worker plus headroom for TLS, file I/O and manifests.
        let slots = memory_bytes.saturating_sub(RUNTIME_RESERVE) / (2 * chunk_bytes);
        if slots == 0 {
            return Err("memory budget needs 64 MiB plus twice the chunk size for one worker");
        }
        Ok(Self {
            memory_bytes,
            chunk_bytes,
            workers: jobs.min(slots as usize),
        })
    }

    pub fn memory_bytes(self) -> u64 {
        self.memory_bytes
    }

    pub fn chunk_bytes(self) -> u64 {
        self.chunk_bytes
    }

    pub fn workers(self) -> usize {
        self.workers
    }

    pub(crate) fn check_memory(self) -> Result<u64, TransferError> {
        let peak = peak_rss_bytes()?;
        if peak > self.memory_bytes {
            return Err(TransferError::local(format!(
                "Peak RSS {peak} bytes exceeded the {}-byte memory budget. Reduce --jobs or --chunk-mib",
                self.memory_bytes
            )));
        }
        Ok(peak)
    }
}
