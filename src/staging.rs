use std::{
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    time::{Duration, Instant},
};

use backblaze::{
    UploadOptions,
    files::{
        FileVersion,
        download::{DownloadOptions, DownloadReader},
    },
};
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tokio::io::AsyncWriteExt;

use crate::{
    MIB, Transfer, TransferError, WeightFile,
    storage::{matches_weight, mbps},
    validate_ceiling, validate_segment,
};

type Result<T> = std::result::Result<T, TransferError>;

/// Measurements and verified files for one staging invocation.
#[derive(Debug, Deserialize, Serialize)]
pub struct TransferReport {
    pub schema: u32,
    pub host: String,
    pub region: String,
    pub files: Vec<WeightFile>,
    pub downloaded_bytes: u64,
    pub reused_ranges: u64,
    pub throughput_mbps: f64,
    pub ceiling_mbps: f64,
    pub ceiling_percentage: f64,
    pub cold_start_seconds: f64,
    pub peak_rss_bytes: u64,
    pub memory_budget_bytes: u64,
}

impl Transfer {
    /// Transfer a generated shard both ways using the demo model and version.
    pub async fn demo(&self) -> Result<TransferReport> {
        if self.layout.weights() != format!("{}weights/demo/v1/", self.layout.root()) {
            return Err(TransferError::input(
                "Use the demo model and version for demo",
            ));
        }
        let temp = tempfile::tempdir().map_err(local_io)?;
        let source = temp.path().join("weight.bin");
        eprintln!("Generating one synthetic 32 MiB model shard");
        let seed = include_bytes!("../examples/seed.txt");
        let block: Vec<_> = seed.iter().copied().cycle().take(64 * 1024).collect();
        let mut output = fs::File::create(&source).map_err(local_io)?;
        for _ in 0..512 {
            output.write_all(&block).map_err(local_io)?;
        }
        drop(output);
        let upload_options = self.demo_upload_options();
        self.push_with_options(&[source], upload_options.clone())
            .await?;
        let ceiling = self.measure_receive_ceiling().await?;
        self.pull_with_options(
            &temp.path().join("staged"),
            "local",
            ceiling,
            upload_options,
        )
        .await
    }

    /// Measure two parallel receive-only probes on up to 256 MiB of the largest weight.
    pub async fn measure_receive_ceiling(&self) -> Result<f64> {
        let manifest = self.read_manifest().await?;
        let weight = manifest
            .files
            .iter()
            .max_by_key(|entry| entry.bytes)
            .unwrap();
        let key = self.key(&weight.name);
        let version = self.weight_version(&key, weight).await?;
        let bytes = weight.bytes.min(256 * MIB);
        let chunk = self.limits.chunk_bytes();
        let count = bytes.div_ceil(chunk);
        let mut ceiling: f64 = 0.0;
        for attempt in 1..=2 {
            eprintln!("Measuring B2 receive rate {attempt} of 2 ({bytes} bytes, {count} ranges)");
            let started = Instant::now();
            let mut received = stream::iter(0..count)
                .map(|index| {
                    let key = &key;
                    let version = &version;
                    async move {
                        let offset = index * chunk;
                        let length = chunk.min(bytes - offset);
                        let mut reader = self.open_range(key, version, offset, length).await?;
                        copy_range(&mut reader, &mut tokio::io::sink(), length).await
                    }
                })
                .buffer_unordered(self.limits.workers());
            let mut completed = 0;
            while let Some(result) = received.next().await {
                result?;
                show_progress("Receive probe", completed, count);
                completed += 1;
            }
            let rate = mbps(bytes, started.elapsed());
            println!("B2 receive probe {attempt} {rate:.2} Mbit/s");
            ceiling = ceiling.max(rate);
        }
        self.limits.check_memory()?;
        Ok(ceiling)
    }

    /// Stage and verify the manifest's files in the destination and publish one report.
    pub async fn pull(
        &self,
        destination: &Path,
        host: &str,
        network_ceiling_mbps: f64,
    ) -> Result<TransferReport> {
        self.pull_with_options(
            destination,
            host,
            network_ceiling_mbps,
            UploadOptions::default(),
        )
        .await
    }

    async fn pull_with_options(
        &self,
        destination: &Path,
        host: &str,
        network_ceiling_mbps: f64,
        upload_options: UploadOptions,
    ) -> Result<TransferReport> {
        validate_segment(host).map_err(TransferError::input)?;
        validate_ceiling(network_ceiling_mbps).map_err(TransferError::input)?;
        let started = Instant::now();
        eprintln!("Reading the weight manifest");
        let manifest = self.read_manifest().await?;
        let state = destination.join(".b2-transfer");
        fs::create_dir_all(destination).map_err(local_io)?;
        ensure_directory(destination)?;
        ensure_directory(&state)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .custom_flags(libc::O_NOFOLLOW)
            .open(state.join("lock"))
            .map_err(local_io)?;
        lock.try_lock().map_err(|_| {
            TransferError::local("The staging directory is busy. Retry after the other pull exits")
        })?;

        let mut downloaded_bytes = 0;
        let mut reused_ranges = 0;
        let mut transfer_time = Duration::ZERO;
        for (index, weight) in manifest.files.iter().enumerate() {
            eprintln!(
                "Staging {} of {} ({}, {} bytes)",
                index + 1,
                manifest.files.len(),
                weight.name,
                weight.bytes
            );
            let ready = destination.join(&weight.name);
            match fs::symlink_metadata(&ready) {
                Ok(metadata) => {
                    if !metadata.is_file() || !verify_existing(&ready, weight)? {
                        return Err(TransferError::integrity(
                            "Destination already exists with different bytes. Use a new directory",
                        ));
                    }
                    continue;
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(local_io(error)),
            }

            let key = self.key(&weight.name);
            let version = self.weight_version(&key, weight).await?;
            let identity = format!(
                "{key}\n{}\n{}\n{}",
                weight.bytes,
                weight.sha256,
                self.limits.chunk_bytes()
            );
            let checkpoints = state.join(format!("{:x}", Sha256::digest(identity)));
            ensure_directory(&checkpoints)?;
            remove_incomplete(&checkpoints)?;
            let (bytes, reused, elapsed) = self
                .stage_ranges(&key, &version, weight, &checkpoints)
                .await?;
            downloaded_bytes += bytes;
            reused_ranges += reused;
            transfer_time += elapsed;
            eprintln!(
                "Verifying SHA-256 and assembling {} ({} bytes)",
                weight.name, weight.bytes
            );
            let assembly = assemble(&ready, &checkpoints, weight, self.limits.chunk_bytes());
            if assembly.is_ok() || assembly.as_ref().is_err_and(|error| error.exit_code() == 5) {
                for index in 0..weight.bytes.div_ceil(self.limits.chunk_bytes()) {
                    fs::remove_file(checkpoints.join(index.to_string())).map_err(local_io)?;
                }
                fs::remove_dir(checkpoints).map_err(local_io)?;
            }
            assembly?;
        }
        let throughput_mbps = mbps(downloaded_bytes, transfer_time);
        let ceiling_percentage = (throughput_mbps / network_ceiling_mbps) * 100.0;
        if !ceiling_percentage.is_finite() {
            return Err(TransferError::input(
                "Network ceiling is too small to calculate a percentage",
            ));
        }
        let report = TransferReport {
            schema: 1,
            host: host.to_owned(),
            region: self.region.clone(),
            files: manifest.files,
            downloaded_bytes,
            reused_ranges,
            throughput_mbps,
            ceiling_mbps: network_ceiling_mbps,
            ceiling_percentage,
            cold_start_seconds: started.elapsed().as_secs_f64(),
            peak_rss_bytes: self.limits.check_memory()?,
            memory_budget_bytes: self.limits.memory_bytes(),
        };
        let report_key = self.key(&format!("transfer-reports/{host}.json"));
        eprintln!("Publishing transfer report to {report_key}");
        self.upload_json(&report_key, &report, upload_options)
            .await?;
        println!(
            "Verified {} staged file(s), reused {reused_ranges} completed range(s)",
            report.files.len()
        );
        println!(
            "Ranged pull throughput {throughput_mbps:.2} Mbit/s ({ceiling_percentage:.2}% of {:.2} Mbit/s receive ceiling), {} new bytes",
            network_ceiling_mbps, report.downloaded_bytes
        );
        println!(
            "Cold start {:.2} s, peak RSS {} bytes (budget {} bytes)",
            report.cold_start_seconds, report.peak_rss_bytes, report.memory_budget_bytes
        );
        println!("Report {report_key}");
        Ok(report)
    }

    async fn weight_version(&self, key: &str, weight: &WeightFile) -> Result<FileVersion> {
        self.current(key)
            .await?
            .filter(|version| matches_weight(version, weight))
            .ok_or_else(|| {
                TransferError::integrity(
                    "Listed B2 weight did not match the manifest. Check the model version",
                )
            })
    }

    async fn open_range(
        &self,
        key: &str,
        version: &FileVersion,
        offset: u64,
        length: u64,
    ) -> Result<DownloadReader> {
        let reader = self
            .files
            .download_content(
                &self.bucket,
                key,
                DownloadOptions::default().with_range(offset as i64, length as i64),
            )
            .await
            .map_err(|error| self.sdk_error("ranged weight download", error))?;
        if reader.metadata().file_id.as_ref() != Some(&version.file_id)
            || reader.metadata().content_length != length
        {
            return Err(TransferError::integrity(
                "B2 weight changed during download. Retry after checking the manifest",
            ));
        }
        Ok(reader)
    }

    async fn stage_ranges(
        &self,
        key: &str,
        version: &FileVersion,
        weight: &WeightFile,
        checkpoints: &Path,
    ) -> Result<(u64, u64, Duration)> {
        let chunk = self.limits.chunk_bytes();
        let count = weight.bytes.div_ceil(chunk);
        eprintln!(
            "Checking and fetching {count} ranges with up to {} workers",
            self.limits.workers()
        );
        let started = Instant::now();
        let mut ranges = stream::iter(0..count)
            .map(|index| async move {
                let offset = index * chunk;
                let length = chunk.min(weight.bytes - offset);
                let completed = checkpoints.join(index.to_string());
                match fs::symlink_metadata(&completed) {
                    Ok(metadata) if metadata.is_file() && metadata.len() == length => {
                        return Ok((0, 1));
                    }
                    Ok(metadata) if metadata.is_file() => {
                        fs::remove_file(&completed).map_err(local_io)?
                    }
                    Ok(_) => {
                        return Err(TransferError::local(
                            "Unexpected entry in the range checkpoint directory",
                        ));
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(local_io(error)),
                }
                let mut reader = self.open_range(key, version, offset, length).await?;
                let (file, temporary) = NamedTempFile::new_in(checkpoints)
                    .map_err(local_io)?
                    .into_parts();
                let mut file = tokio::fs::File::from_std(file);
                copy_range(&mut reader, &mut file, length).await?;
                file.flush().await.map_err(local_io)?;
                file.sync_all().await.map_err(local_io)?;
                temporary
                    .persist_noclobber(completed)
                    .map_err(|error| local_io(error.error))?;
                Ok::<_, TransferError>((length, 0))
            })
            .buffer_unordered(self.limits.workers());
        let mut bytes = 0;
        let mut reused = 0;
        let mut completed = 0;
        while let Some(result) = ranges.next().await {
            let (received, existing) = result?;
            bytes += received;
            reused += existing;
            show_progress("Weight ranges", completed, count);
            completed += 1;
        }
        Ok((bytes, reused, started.elapsed()))
    }
}

async fn copy_range(
    reader: &mut DownloadReader,
    destination: &mut (impl tokio::io::AsyncWrite + Unpin),
    length: u64,
) -> Result<()> {
    let bytes = tokio::io::copy(reader, destination).await.map_err(|error| {
        if error.kind() == io::ErrorKind::StorageFull {
            local_io(error)
        } else {
            TransferError::local("Could not complete a weight range. Check the disk and connection, then retry the pull")
        }
    })?;
    if bytes != length {
        return Err(TransferError::integrity(
            "Incomplete weight range. Retry the pull",
        ));
    }
    Ok(())
}

fn show_progress(label: &str, completed: u64, total: u64) {
    let next = completed + 1;
    if next * 10 / total > completed * 10 / total {
        eprintln!("{label} {next} of {total} complete");
    }
}

fn ensure_directory(path: &Path) -> Result<()> {
    match fs::create_dir(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            if fs::symlink_metadata(path).map_err(local_io)?.is_dir() {
                Ok(())
            } else {
                Err(TransferError::local(
                    "Use a real directory for staging and its checkpoints",
                ))
            }
        }
        Err(error) => Err(local_io(error)),
    }
}

fn open_local(path: &Path) -> io::Result<fs::File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
}

fn verify_existing(path: &Path, weight: &WeightFile) -> Result<bool> {
    eprintln!(
        "Verifying existing {} ({} bytes)",
        weight.name, weight.bytes
    );
    let mut file = open_local(path).map_err(local_io)?;
    if file.metadata().map_err(local_io)?.len() != weight.bytes {
        return Ok(false);
    }
    let mut digest = Sha256::new();
    let count = hash_copy(&mut file, &mut digest, &mut io::sink())?;
    Ok(count == weight.bytes && format!("{:x}", digest.finalize()) == weight.sha256)
}

fn remove_incomplete(stage: &Path) -> Result<()> {
    for entry in fs::read_dir(stage).map_err(local_io)? {
        let entry = entry.map_err(local_io)?;
        if entry.file_name().to_string_lossy().starts_with(".tmp")
            && entry.file_type().map_err(local_io)?.is_file()
        {
            fs::remove_file(entry.path()).map_err(local_io)?;
        }
    }
    Ok(())
}

fn assemble(ready: &Path, stage: &Path, weight: &WeightFile, chunk: u64) -> Result<()> {
    let mut output = NamedTempFile::new_in(stage).map_err(local_io)?;
    let mut digest = Sha256::new();
    let mut total = 0;
    for index in 0..weight.bytes.div_ceil(chunk) {
        let mut input = open_local(&stage.join(index.to_string())).map_err(local_io)?;
        total += hash_copy(&mut input, &mut digest, &mut output)?;
    }
    if total != weight.bytes || format!("{:x}", digest.finalize()) != weight.sha256 {
        return Err(TransferError::integrity(
            "Staged SHA-256 or size did not match the manifest. Retry to fetch new ranges",
        ));
    }
    output.as_file().sync_all().map_err(local_io)?;
    output
        .persist_noclobber(ready)
        .map_err(|error| local_io(error.error))?;
    Ok(())
}

fn hash_copy(
    source: &mut impl Read,
    digest: &mut Sha256,
    destination: &mut impl Write,
) -> Result<u64> {
    let mut buffer = [0; 128 * 1024];
    let mut bytes = 0;
    loop {
        let count = source.read(&mut buffer).map_err(local_io)?;
        if count == 0 {
            return Ok(bytes);
        }
        digest.update(&buffer[..count]);
        destination.write_all(&buffer[..count]).map_err(local_io)?;
        bytes += count as u64;
    }
}

fn local_io(error: io::Error) -> TransferError {
    TransferError::local(format!(
        "Staging disk operation failed ({}). Check free space and permissions",
        error.kind()
    ))
}
