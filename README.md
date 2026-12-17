# Parallel model weight staging in Rust

Pre-stage model weights onto a local disk with resumable parallel uploads and ranged downloads. The Rust CLI and library verify each shard against a SHA-256 manifest before exposing its ready file. They store the weights, manifest and cold-start report in [Backblaze B2 Cloud Storage](https://www.backblaze.com/sign-up/ai-cloud-storage?utm_source=github&utm_medium=referral&utm_campaign=ai_artifacts&utm_content=b2ai-rust-high-throughput-transfer) using the native Backblaze Rust SDK.

## Example output

The demo transfers one generated shard both ways. It prints push and pull throughput, the pull's share of the measured receive rate, cold-start time and peak resident memory. In B2, check `weights/demo/v1/weight.bin`, `manifest.json` and `transfer-reports/local.json` under your prefix.

In one 2 GiB test on macOS, the resumed pull staged new ranges at 73.30 Mbit/s, or 80.49% of the node's 91.06 Mbit/s download capacity measured separately with `networkQuality` in download-only mode. Staging and SHA-256 verification took 237.01 seconds. The [measurement details](docs/commands.md#measurements) explain how to supply a measured rate from your own node.

## Why Backblaze B2

Multipart uploads can send or resume parts in parallel. Ranged reads let each node fetch independent portions of a shard concurrently and retain completed ranges on its staging disk.

## Quick start

Install [Rust](https://www.rust-lang.org/tools/install) and create a bucket and scoped key using [B2 setup](docs/setup-b2.md). `b2-weight-transfer` is a sample, not part of the official B2 CLI. It reads [.env.example](.env.example) variables from the environment or the `.env` in your current directory.

The demo uploads a synthetic shard under your scoped prefix, measures the B2 receive path and verifies the staged copy in a temporary local directory.

```bash
cargo install --locked --git https://github.com/backblaze-b2-samples/b2-rust-high-throughput-transfer
b2-weight-transfer demo --prefix "$B2_SAMPLE_ROOT"
```

The [walkthrough](docs/walkthrough.md) stages several committed example shards and checks the files and report.

Remove only this demo's weight, manifest and report versions under the same prefix after inspecting them.

```bash
b2-weight-transfer clean-demo --prefix "$B2_SAMPLE_ROOT"
```

## When to use it

Use it to publish a fixed model version and stage its shards onto a Linux or macOS machine before loading weights for inference or training. Use your node's mounted NVMe path as `--destination` when available. For continuously changing files or a bucket-wide backup, use a sync or backup tool.

## Limits

The sample accepts up to 256 nonempty regular shards with at most 10,000 parts or ranges each. Shard basenames must be distinct regardless of case. Use 1 to 96 ASCII letters, digits, hyphens, underscores or periods, starting with a letter or digit. `manifest.json` and `transfer-reports` are reserved. The memory budget reduces effective concurrency and the sample checks peak process RSS. Test the budget on the target host. Allow disk space for the assembled shard and its range files during verification, plus previously staged shards.

Treat published model versions as immutable and use one publisher per prefix, model and version. Use a new version for changed weights. For a resumed upload, keep the source files and chunk size unchanged. For a resumed pull, keep the destination, manifest and chunk size unchanged.

## FAQ

**Do I need a GPU?**
Setup, demo and verification run on CPU. The sample stages bytes for model loading elsewhere.

**Where do completed ranges go?**
They stay under `.b2-transfer/` in your destination until the assembled file passes SHA-256. Rerun the same pull after an interruption.

**How is the receive ceiling calculated?**
The default is the faster of two timed parallel reads into a discard sink on the same B2 path. It is a measured application-level reference rate. Supply a rate measured on your node with `--ceiling-mbps` to reuse it. See the [measurement details](docs/commands.md#measurements).

**Can I use my own shards?**
Pass their paths to `push` and use the same prefix, model and version in `pull`. See the [walkthrough](docs/walkthrough.md).

## Docs and license

- [Commands and measurement details](docs/commands.md)
- [Bucket and key setup](docs/setup-b2.md)
- [MIT license](LICENSE) and [third-party notices](THIRD_PARTY_NOTICES.md)
