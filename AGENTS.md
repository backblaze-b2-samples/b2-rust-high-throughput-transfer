# AGENTS.md

`b2-weight-transfer` stages model weights with parallel native B2 transfers.

- Start with the CLI in `src/main.rs` or the `Transfer` API exported from `src/lib.rs`.
- Keep B2 calls and manifests in `src/storage.rs`. Keep range planning, disk checkpoints and transfer measurements in `src/staging.rs`.
- Exercise the workflow with the inputs in `examples/` and [docs/walkthrough.md](docs/walkthrough.md).

## Commands

| Purpose | Command | Needs B2 credentials |
|---|---|---|
| Setup | `make setup` | No |
| Offline tests | `make offline` | No |
| Demo against real B2 | `make demo PREFIX="$B2_SAMPLE_ROOT"` | Yes |
| Interrupted transfers and verification | `make test PREFIX="$B2_SAMPLE_ROOT"` | Yes |
| Cleanup | `b2-weight-transfer clean-demo --prefix "$B2_SAMPLE_ROOT"` | Yes |

## B2 integration

`Transfer::connect` in `src/storage.rs` uses the native Backblaze Rust SDK with the user agent `b2ai-rust-high-throughput-transfer`. The live test's verification client also sets it. Configuration uses `B2_APPLICATION_KEY_ID`, `B2_APPLICATION_KEY`, `B2_BUCKET_NAME` and `B2_REGION` from the environment or `.env`. `B2_PUBLIC_URL_BASE` is an optional standard placeholder for public links. The sample uses authenticated native requests.

Use a fresh `--prefix` for each live case. The default is `b2-rust-high-throughput-transfer/<timestamp>/`. Resume keeps the original prefix. Delete only the exact versions created by the demo or test.

## Conventions

- Keep `.env`, `.local/`, credentials, bucket names and B2 IDs out of commits and output.
- Keep progress on stderr, and report errors by actionable category. Never pass raw SDK diagnostics through to the console.
- Treat manifests as untrusted. Verify sizes and SHA-256 before exposing a ready file. Preserve resume state on interruption.
