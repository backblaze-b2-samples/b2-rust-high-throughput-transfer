use std::{
    fs,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use backblaze::transport::{
    BoxFuture, HttpTransport, RequestBody, ResponseBody, Simulator, TransportError,
};
use http::{
    Request, Response,
    header::{AUTHORIZATION, USER_AGENT},
};

use super::*;

#[derive(Debug)]
struct CheckedTransport {
    simulator: Simulator,
    basic_authorizations: AtomicUsize,
}

fn assert_user_agent<T>(request: &Request<T>) {
    assert!(
        request
            .headers()
            .get(USER_AGENT)
            .and_then(|header| header.to_str().ok())
            .is_some_and(|agent| agent
                .split_ascii_whitespace()
                .any(|part| { part == "b2ai-rust-high-throughput-transfer" })),
        "every native B2 request must carry the sample user agent"
    );
}

impl HttpTransport for CheckedTransport {
    fn execute(
        &self,
        request: Request<Bytes>,
    ) -> BoxFuture<'_, std::result::Result<Response<Bytes>, TransportError>> {
        assert_user_agent(&request);
        if request
            .headers()
            .get(AUTHORIZATION)
            .is_some_and(|header| header.as_bytes().starts_with(b"Basic "))
        {
            self.basic_authorizations.fetch_add(1, Ordering::Relaxed);
        }
        self.simulator.execute(request)
    }

    fn execute_upload(
        &self,
        request: Request<RequestBody>,
    ) -> BoxFuture<'_, std::result::Result<Response<Bytes>, TransportError>> {
        assert_user_agent(&request);
        self.simulator.execute_upload(request)
    }

    fn execute_stream(
        &self,
        request: Request<Bytes>,
    ) -> BoxFuture<'_, std::result::Result<Response<ResponseBody>, TransportError>> {
        assert_user_agent(&request);
        self.simulator.execute_stream(request)
    }
}

async fn simulated_transfer() -> (Transfer, Arc<CheckedTransport>) {
    let simulator = Simulator::with_credentials("simulator-user", "simulator-password");
    simulator.seed("weight-demo-bucket");
    let transport = Arc::new(CheckedTransport {
        simulator,
        basic_authorizations: AtomicUsize::new(0),
    });
    let config = Config {
        key_id: "simulator-user".into(),
        key: "simulator-password".into(),
        bucket: BucketName::new("weight-demo-bucket").unwrap(),
        region: "simulator".into(),
    };
    let layout = Layout::new("sample/test", "demo", "v1").unwrap();
    let limits = Limits::new(192, 5, 2).unwrap();
    let options = ClientOptions::new()
        .with_transport(transport.clone())
        .with_api_base("http://b2sim.invalid")
        .with_danger_accept_any_host();
    (
        Transfer::connect_with_options(config, layout, limits, options)
            .await
            .unwrap(),
        transport,
    )
}

#[tokio::test]
async fn native_requests_use_the_sample_user_agent() {
    let (transfer, transport) = simulated_transfer().await;
    assert_eq!(transport.basic_authorizations.load(Ordering::Relaxed), 1);
    let work = tempfile::tempdir().unwrap();
    let source = work.path().join("weight.bin");
    let bytes = vec![0x35; 6 * 1024 * 1024];
    fs::write(&source, &bytes).unwrap();
    transfer.push(&[source]).await.unwrap();
    let destination = work.path().join("staged");
    transfer.pull(&destination, "local", 50.0).await.unwrap();
    assert!(fs::read(destination.join("weight.bin")).unwrap() == bytes);
    transfer.clean_demo().await.unwrap();
    let calls = transport.simulator.calls();
    for operation in [
        "b2_start_large_file",
        "b2_upload_part",
        "b2_finish_large_file",
        "b2_download_file_by_name",
        "b2_list_file_names",
    ] {
        assert!(
            calls.get(operation).copied().unwrap_or(0) > 0,
            "missing native operation {operation}"
        );
    }
}

#[tokio::test]
async fn demo_cleanup_preserves_ordinary_weight_manifest_and_report() {
    let (transfer, _) = simulated_transfer().await;
    let work = tempfile::tempdir().unwrap();
    let source = work.path().join("weight.bin");
    fs::write(&source, b"ordinary weight at the demo model path").unwrap();
    transfer.push(&[source]).await.unwrap();
    transfer
        .pull(&work.path().join("staged"), "local", 50.0)
        .await
        .unwrap();

    let mut expected = Vec::new();
    for name in ["weight.bin", MANIFEST_NAME, "transfer-reports/local.json"] {
        let key = transfer.key(name);
        let original = transfer.current(&key).await.unwrap().unwrap();
        expected.push((key, original.file_id));
    }

    transfer.clean_demo().await.unwrap();
    for (key, original) in expected {
        assert!(
            transfer
                .current(&key)
                .await
                .unwrap()
                .is_some_and(|version| version.file_id == original),
            "demo cleanup did not preserve the ordinary version of {key}"
        );
    }
}

#[tokio::test]
async fn a_manifest_cannot_write_outside_the_staging_directory() {
    let (transfer, _) = simulated_transfer().await;
    let work = tempfile::tempdir().unwrap();
    let destination = work.path().join("staged");
    let unsafe_manifest = Manifest {
        schema: 1,
        files: vec![WeightFile {
            name: "../escaped.bin".into(),
            bytes: 1,
            sha256: "a".repeat(64),
        }],
    };
    transfer
        .upload_json(
            &transfer.key(MANIFEST_NAME),
            &unsafe_manifest,
            Default::default(),
        )
        .await
        .unwrap();
    let result = transfer
        .pull(&destination, "local", 50.0)
        .await
        .unwrap_err();
    assert_eq!(result.exit_code(), 5);
    assert!(!destination.exists());
    assert!(!work.path().join("escaped.bin").exists());
    assert!(
        transfer
            .current(&transfer.key("transfer-reports/local.json"))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_corrupt_weight_does_not_become_ready() {
    let (transfer, _) = simulated_transfer().await;
    let work = tempfile::tempdir().unwrap();
    let name = "weight.bin";
    let key = transfer.key(name);
    let expected = b"expected";
    let wrong = b"modified";
    let claimed = format!("{:x}", Sha256::digest(expected));
    let options = UploadOptions::default().with_file_info(SHA256_METADATA, &claimed);
    transfer
        .files
        .upload(
            &transfer.bucket_id,
            &key,
            Bytes::from_static(wrong),
            options,
        )
        .await
        .unwrap();
    let manifest = Manifest {
        schema: 1,
        files: vec![WeightFile {
            name: name.into(),
            bytes: expected.len() as u64,
            sha256: claimed,
        }],
    };
    transfer
        .upload_json(&transfer.key(MANIFEST_NAME), &manifest, Default::default())
        .await
        .unwrap();
    let destination = work.path().join("staged");
    let result = transfer
        .pull(&destination, "local", 50.0)
        .await
        .unwrap_err();
    assert_eq!(result.exit_code(), 5);
    assert!(!destination.join(name).exists());
    assert!(
        transfer
            .current(&transfer.key("transfer-reports/local.json"))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fs::read_dir(destination.join(".b2-transfer"))
            .unwrap()
            .count(),
        1
    );
}
