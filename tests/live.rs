use std::{
    collections::HashMap,
    env,
    fs::{self, File},
    io::{BufReader, Read, Write},
    path::Path,
    process::{Child, Command},
    time::{Duration, Instant},
};

use backblaze::{
    Client, ClientOptions,
    files::{FileEntry, FileVersion, ListOptions, ListPartsOptions, ListUnfinishedOptions},
    types::{BucketId, BucketName, FileId},
};
use futures_util::{TryStreamExt, pin_mut};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;

fn checked<T, E>(outcome: Result<T, E>, message: &str) -> T {
    outcome.unwrap_or_else(|_| panic!("{message}"))
}

fn test_root() -> String {
    let prefix = env::var("TRANSFER_TEST_PREFIX").expect("set TRANSFER_TEST_PREFIX");
    let prefix = prefix.trim_end_matches('/');
    let suffix = prefix
        .strip_prefix("b2-rust-high-throughput-transfer/")
        .expect("use a dedicated sample test prefix");
    assert!(
        !suffix.is_empty()
            && suffix
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    );
    format!("{prefix}/")
}

async fn test_client() -> (Client, BucketName, backblaze::types::BucketId) {
    let file: HashMap<_, _> = dotenvy::from_path_iter(".env")
        .map(|iter| {
            checked(
                iter.collect::<Result<_, _>>(),
                "Fix the syntax of the test .env using .env.example",
            )
        })
        .unwrap_or_default();
    let config = |name| {
        env::var(name)
            .ok()
            .or_else(|| file.get(name).cloned())
            .expect("configure the test bucket")
    };
    let client = checked(
        Client::new(
            config("B2_APPLICATION_KEY_ID"),
            config("B2_APPLICATION_KEY"),
            ClientOptions::new().with_user_agent_suffix("b2ai-rust-high-throughput-transfer"),
        )
        .await,
        "could not authorize the B2 verification client",
    );
    let name = checked(
        BucketName::new(config("B2_BUCKET_NAME")),
        "invalid test bucket name",
    );
    let bucket = checked(
        client.buckets().get(name.as_str()).await,
        "could not resolve the test bucket",
    );
    (client, name, bucket.bucket_id)
}

fn live_test_command(directory: &Path) -> Command {
    let mut command = Command::new(env::current_exe().unwrap());
    command
        .args([
            "--ignored",
            "--exact",
            "live_interrupted_transfers_resume_within_memory_budget",
            "--nocapture",
        ])
        .env_clear()
        .env(
            "TRANSFER_TEST_PREFIX",
            "b2-rust-high-throughput-transfer/config-negative/",
        )
        .env("TRANSFER_TEST_MIB", "256")
        .current_dir(directory);
    command
}

#[test]
fn live_test_reports_malformed_dotenv_without_its_value() {
    let working = tempfile::tempdir().expect("create a configuration fixture directory");
    fs::create_dir(working.path().join(".local")).unwrap();
    let marker = "synthetic-config-parse-marker";
    fs::write(
        working.path().join(".env"),
        format!("B2_APPLICATION_KEY=\"{marker}\n"),
    )
    .unwrap();
    let output = live_test_command(working.path())
        .output()
        .expect("run the live verifier with the malformed fixture");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(101));
    assert!(
        !stdout.contains(marker) && !stderr.contains(marker),
        "the live verifier disclosed a configuration value"
    );
    assert!(stderr.contains("Fix the syntax of the test .env using .env.example"));
}

#[test]
fn live_test_rejects_an_invalid_measured_ceiling_before_authorization() {
    let working = tempfile::tempdir().expect("create a configuration fixture directory");
    fs::write(
        working.path().join(".env"),
        "B2_APPLICATION_KEY=\"invalid\n",
    )
    .unwrap();
    let output = live_test_command(working.path())
        .env("TRANSFER_TEST_CEILING_MBPS", "0")
        .output()
        .expect("run the live verifier with an invalid measured ceiling");
    assert_eq!(output.status.code(), Some(101));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr
            .contains("Set TRANSFER_TEST_CEILING_MBPS to a finite, positive measured receive rate"),
        "the live verifier did not reject a zero measured ceiling before reading credentials"
    );
}

async fn read_object(client: &Client, bucket: &BucketName, key: &str, max: u64) -> Vec<u8> {
    let reader = checked(
        client
            .files()
            .download_content(bucket, key, Default::default())
            .await,
        "could not read back the object",
    );
    let mut body = Vec::new();
    checked(
        reader.take(max).read_to_end(&mut body).await,
        "could not read the complete object body",
    );
    assert!(
        body.len() < max as usize,
        "verification object exceeded its size bound"
    );
    body
}

async fn delete_versions(client: &Client, bucket: &backblaze::types::BucketId, key: &str) {
    let files = client.files();
    let entries = checked(
        files.list_versions(bucket, ListOptions::default().with_prefix(key)),
        "could not list versions for the exact verification key",
    );
    pin_mut!(entries);
    while let Some(entry) = checked(entries.try_next().await, "could not read version listing") {
        if let FileEntry::File(file) = entry
            && file.file_name == key
        {
            checked(
                files
                    .delete_version(&file.file_id, key, Default::default())
                    .await,
                "could not delete the exact verification version",
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires B2 credentials and a fresh test prefix"]
async fn live_push_publishes_manifest_and_matching_bytes() {
    let prefix = test_root();
    let work = tempfile::tempdir_in(".local").expect("create local verification directory");
    let source = work.path().join("shard.bin");
    let contents = b"Synthetic model shard for the SDK upload contract.\n";
    fs::write(&source, contents).unwrap();
    let push = Command::new(env!("CARGO_BIN_EXE_b2-weight-transfer"))
        .args([
            "push",
            "--prefix",
            &prefix,
            "--model",
            "contract",
            "--version",
            "v1",
        ])
        .arg(&source)
        .output()
        .expect("execute the sample push");
    assert!(
        push.status.success(),
        "push must upload and publish a manifest: {}",
        String::from_utf8_lossy(&push.stderr)
    );

    let (client, bucket, bucket_id) = test_client().await;
    let manifest_key = format!("{prefix}weights/contract/v1/manifest.json");
    let data_key = format!("{prefix}weights/contract/v1/shard.bin");
    let manifest = read_object(&client, &bucket, &manifest_key, 65_536).await;
    let data = read_object(&client, &bucket, &data_key, 65_536).await;
    let manifest: Value = serde_json::from_slice(&manifest).unwrap();
    let digest = format!("{:x}", Sha256::digest(contents));
    assert_eq!(manifest["files"][0]["name"], "shard.bin");
    assert_eq!(manifest["files"][0]["bytes"], contents.len());
    assert_eq!(manifest["files"][0]["sha256"], digest);
    assert_eq!(data, contents);
    for key in [&data_key, &manifest_key] {
        delete_versions(&client, &bucket_id, key).await;
    }
    println!(
        "Read back {data_key} ({} bytes, SHA-256 {digest}) and {manifest_key}; exact versions removed",
        data.len()
    );
}

#[tokio::test]
#[ignore = "requires B2 credentials and a fresh test prefix"]
async fn live_pull_stages_verified_bytes_and_report() {
    let prefix = test_root();
    let work = tempfile::tempdir_in(".local").expect("create local verification directory");
    let source = work.path().join("shard.bin");
    let contents: Vec<u8> = (0..11 * 1024 * 1024_u32)
        .map(|i| ((i ^ (i >> 12)) % 251) as u8)
        .collect();
    fs::write(&source, &contents).unwrap();
    let command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_b2-weight-transfer"));
        command.args(["--prefix", &prefix, "--chunk-mib", "5"]);
        command
    };
    let push = command()
        .args(["push", "--model", "pull-contract", "--version", "v1"])
        .arg(&source)
        .output()
        .expect("execute the sample push");
    assert!(
        push.status.success(),
        "{}",
        String::from_utf8_lossy(&push.stderr)
    );
    let destination = work.path().join("received");
    let pull = command()
        .args([
            "pull",
            "--model",
            "pull-contract",
            "--version",
            "v1",
            "--host",
            "contract",
            "--ceiling-mbps",
            "50",
            "--destination",
        ])
        .arg(&destination)
        .output()
        .expect("execute the sample pull");
    let (client, bucket, bucket_id) = test_client().await;
    let key_root = format!("{prefix}weights/pull-contract/v1/");
    let report_key = format!("{key_root}transfer-reports/contract.json");
    let report = if pull.status.success() {
        read_object(&client, &bucket, &report_key, 65_536).await
    } else {
        Vec::new()
    };
    for key in [
        &report_key,
        &format!("{key_root}manifest.json"),
        &format!("{key_root}shard.bin"),
    ] {
        delete_versions(&client, &bucket_id, key).await;
    }
    assert!(
        pull.status.success(),
        "pull failed: {}",
        String::from_utf8_lossy(&pull.stderr)
    );
    let staged = fs::read(destination.join("shard.bin")).expect("read staged weight");
    assert!(
        contents == staged,
        "every staged byte must match the source"
    );
    let report: Value = serde_json::from_slice(&report).unwrap();
    let digest = format!("{:x}", Sha256::digest(&contents));
    assert_eq!(report["files"][0]["sha256"], digest);
    assert_eq!(report["downloaded_bytes"], contents.len());
    assert_eq!(report["ceiling_mbps"], 50.0);
    assert!(report["cold_start_seconds"].as_f64().unwrap() > 0.0);
    assert!(
        report["peak_rss_bytes"].as_u64().unwrap()
            <= report["memory_budget_bytes"].as_u64().unwrap()
    );
    println!(
        "Verified {} bytes across three ranges, SHA-256 {digest}, report {report_key}; exact versions removed",
        staged.len()
    );
}

const MIB: u64 = 1024 * 1024;
const CHUNK_MIB: u64 = 16;
const TEST_TIMEOUT: Duration = Duration::from_secs(900);

struct Running(Child);

impl Running {
    fn start(command: &mut Command) -> Self {
        Self(command.spawn().expect("start transfer command"))
    }

    fn still_running(&mut self) -> bool {
        self.0.try_wait().expect("check transfer process").is_none()
    }

    fn interrupt(&mut self) {
        self.0.kill().expect("interrupt transfer process");
        let status = self.0.wait().expect("reap interrupted transfer");
        assert!(!status.success(), "interrupted transfer must stop");
    }

    async fn finish(&mut self) {
        let started = Instant::now();
        loop {
            if let Some(status) = self.0.try_wait().expect("check transfer process") {
                assert!(status.success(), "transfer command exited {status}");
                return;
            }
            assert!(started.elapsed() < TEST_TIMEOUT, "transfer took too long");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if self.still_running() {
            self.interrupt();
        }
    }
}

async fn unfinished(client: &Client, bucket: &BucketId, key: &str) -> Option<FileId> {
    let options = ListUnfinishedOptions::default().prefix(key).page_size(10);
    let uploads = checked(
        client
            .files()
            .list_unfinished_large_files(bucket, Some(options)),
        "could not list the scoped unfinished upload",
    );
    pin_mut!(uploads);
    while let Some(upload) = checked(
        uploads.try_next().await,
        "could not read unfinished upload listing",
    ) {
        if upload.file_name == key {
            return Some(upload.file_id);
        }
    }
    None
}

async fn parts(client: &Client, id: &FileId) -> (u64, u64) {
    let entries = checked(
        client
            .files()
            .list_parts(id, Some(ListPartsOptions::default().page_size(1000))),
        "could not list completed parts",
    );
    pin_mut!(entries);
    let (mut count, mut bytes) = (0, 0);
    while let Some(part) = checked(
        entries.try_next().await,
        "could not read completed part listing",
    ) {
        count += 1;
        bytes += part.content_length;
    }
    (count, bytes)
}

async fn current(client: &Client, bucket: &BucketId, key: &str) -> Option<FileVersion> {
    let options = ListOptions::default().with_prefix(key).with_page_size(1);
    let entries = checked(
        client.files().list_names(bucket, options),
        "could not list exact test key",
    );
    pin_mut!(entries);
    match checked(
        entries.try_next().await,
        "could not read exact test key listing",
    ) {
        Some(FileEntry::File(file)) if file.file_name == key => Some(file),
        _ => None,
    }
}

fn generate(source: &Path, mib: u64) {
    let mut file = File::create(source).expect("create large fixture");
    let mut block: Vec<u8> = (0..MIB)
        .map(|index| ((index ^ (index >> 11)) % 251) as u8)
        .collect();
    for i in 0..mib {
        block[..8].copy_from_slice(&i.to_le_bytes());
        file.write_all(&block).expect("write large fixture");
    }
}

fn compare_round_trip(source: &Path, staged: &Path, bytes: u64) -> String {
    let mut source = File::open(source).expect("read original weights");
    let mut staged = File::open(staged).expect("read staged weights");
    assert_eq!(staged.metadata().unwrap().len(), bytes);
    let mut expected = vec![0; MIB as usize];
    let mut actual = vec![0; MIB as usize];
    let mut digest = Sha256::new();
    for _ in 0..bytes / MIB {
        source
            .read_exact(&mut expected)
            .expect("read original byte block");
        staged
            .read_exact(&mut actual)
            .expect("read staged byte block");
        assert!(expected == actual, "staged bytes differ from source");
        digest.update(&actual);
    }
    format!("{:x}", digest.finalize())
}

fn completed_ranges(destination: &Path) -> u64 {
    let state = destination.join(".b2-transfer");
    fs::read_dir(state)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .flat_map(|entry| fs::read_dir(entry.path()).into_iter().flatten())
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().parse::<u64>().is_ok())
        .count() as u64
}

#[tokio::test]
#[ignore = "uploads and downloads a generated file against real B2"]
async fn live_interrupted_transfers_resume_within_memory_budget() {
    let prefix = test_root();
    let measured_ceiling = env::var_os("TRANSFER_TEST_CEILING_MBPS").map(|value| {
        let invalid = "Set TRANSFER_TEST_CEILING_MBPS to a finite, positive measured receive rate";
        let rate = value
            .to_str()
            .and_then(|text| text.parse().ok())
            .expect(invalid);
        checked(b2_weight_transfer::validate_ceiling(rate), invalid);
        rate
    });
    let mib: u64 = env::var("TRANSFER_TEST_MIB")
        .map(|value| value.parse().expect("TRANSFER_TEST_MIB must be in MiB"))
        .unwrap_or(2048);
    assert!((256..=8192).contains(&mib) && mib.is_multiple_of(CHUNK_MIB));
    let expected_parts = mib / CHUNK_MIB;
    let bytes = mib * MIB;
    let (client, bucket, bucket_id) = test_client().await;
    let work = tempfile::tempdir_in(".local").expect("create local verification directory");
    let source = work.path().join("weights.bin");
    let destination = work.path().join("staged");
    println!("Generating {bytes} bytes in {expected_parts} upload parts for {prefix}");
    generate(&source, mib);

    let weight_key = format!("{prefix}weights/resume/v1/weights.bin");
    let manifest_key = format!("{prefix}weights/resume/v1/manifest.json");
    let report_key = format!("{prefix}weights/resume/v1/transfer-reports/test-node.json");
    let command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_b2-weight-transfer"));
        command.args(["--prefix", &prefix, "--chunk-mib", "16"]);
        command
    };
    let push = || {
        let mut push = command();
        push.args(["push", "--model", "resume", "--version", "v1"])
            .arg(&source);
        push
    };
    let pull = |ceiling: Option<f64>| {
        let mut pull = command();
        pull.args([
            "pull",
            "--model",
            "resume",
            "--version",
            "v1",
            "--host",
            "test-node",
            "--destination",
        ])
        .arg(&destination);
        if let Some(ceiling) = ceiling {
            pull.arg("--ceiling-mbps").arg(ceiling.to_string());
        }
        pull
    };

    let mut first_push = Running::start(&mut push());
    let started = Instant::now();
    let (previous, completed) = loop {
        assert!(
            first_push.still_running(),
            "upload finished before the interruption"
        );
        assert!(
            started.elapsed() < TEST_TIMEOUT,
            "no multipart checkpoint appeared"
        );
        if let Some(id) = unfinished(&client, &bucket_id, &weight_key).await {
            let (count, uploaded) = parts(&client, &id).await;
            if (1..expected_parts).contains(&count) {
                assert_eq!(uploaded, count * CHUNK_MIB * MIB);
                break (id, count);
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    first_push.interrupt();
    assert!(current(&client, &bucket_id, &manifest_key).await.is_none());
    println!("Interrupted push with {completed} of {expected_parts} B2 parts confirmed by listing");
    Running::start(&mut push()).finish().await;
    let finished = current(&client, &bucket_id, &weight_key)
        .await
        .expect("finished B2 weight");
    assert!(
        finished.file_id == previous,
        "push must finish the interrupted multipart session"
    );
    assert!(unfinished(&client, &bucket_id, &weight_key).await.is_none());
    assert_eq!(finished.content_length, bytes);
    println!("Resumed push finished the original multipart session");

    let mut first_pull = Running::start(&mut pull(Some(measured_ceiling.unwrap_or(50.0))));
    let started = Instant::now();
    loop {
        let count = completed_ranges(&destination);
        assert!(
            first_pull.still_running(),
            "pull finished before the interruption"
        );
        assert!(
            started.elapsed() < TEST_TIMEOUT,
            "no durable ranged checkpoint appeared"
        );
        if (1..expected_parts).contains(&count) {
            first_pull.interrupt();
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !destination.join("weights.bin").exists(),
        "interrupted pull published a ready file"
    );
    assert!(current(&client, &bucket_id, &report_key).await.is_none());
    let reused = completed_ranges(&destination);
    println!("Interrupted pull with {reused} of {expected_parts} completed local ranges");
    Running::start(&mut pull(measured_ceiling)).finish().await;
    let digest = compare_round_trip(&source, &destination.join("weights.bin"), bytes);
    let manifest: Value = serde_json::from_reader(BufReader::new(
        read_object(&client, &bucket, &manifest_key, 65_536)
            .await
            .as_slice(),
    ))
    .unwrap();
    let report: Value =
        serde_json::from_slice(&read_object(&client, &bucket, &report_key, 65_536).await).unwrap();
    assert_eq!(manifest["files"][0]["sha256"], digest);
    assert_eq!(report["files"], manifest["files"]);
    assert_eq!(report["reused_ranges"], reused);
    assert_eq!(report["downloaded_bytes"], bytes - reused * CHUNK_MIB * MIB);
    let peak = report["peak_rss_bytes"].as_u64().unwrap();
    let budget = report["memory_budget_bytes"].as_u64().unwrap();
    assert!(peak <= budget);
    let rate = report["throughput_mbps"].as_f64().unwrap();
    let ceiling = report["ceiling_mbps"].as_f64().unwrap();
    if let Some(expected) = measured_ceiling {
        assert!(
            (ceiling - expected).abs() <= expected * (2.0 * f64::EPSILON),
            "the B2 report changed the independently measured receive rate"
        );
    }
    let percentage = report["ceiling_percentage"].as_f64().unwrap();
    assert!((rate / ceiling * 100.0 - percentage).abs() < 0.001 && rate > 0.0);
    let cold_start = report["cold_start_seconds"].as_f64().unwrap();
    assert!(cold_start > 0.0);
    println!("Matched {bytes} bytes and SHA-256 {digest}");
    println!(
        "Report {report_key}: {rate:.2} Mbit/s / {ceiling:.2} Mbit/s = {percentage:.2}%; cold start {cold_start:.2} s; peak RSS {peak}/{budget} bytes"
    );
    for key in [&report_key, &manifest_key, &weight_key] {
        delete_versions(&client, &bucket_id, key).await;
        assert!(current(&client, &bucket_id, key).await.is_none());
    }
    println!("Verified exact test versions removed");
}
