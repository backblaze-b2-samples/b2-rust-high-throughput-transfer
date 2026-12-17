# Commands

## Install

The [README](../README.md#quick-start) installs the command from GitHub. From a clone, `make install` installs the same command into Cargo's binary directory. Use `cargo run --locked --release -- --help` to try the CLI from source before installing it.

## Reference

| Command | Purpose |
|---|---|
| `b2-weight-transfer push` | Upload the positional shard paths and publish a SHA-256 manifest for `--model` and `--version`. |
| `b2-weight-transfer pull` | Stage the version's files into `--destination` and upload a report named for `--host`. |
| `b2-weight-transfer demo` | Generate one shard, send it both ways and report the measured throughput. |
| `b2-weight-transfer clean-demo` | Remove the tagged versions of the three known demo keys under the given root. |
| `b2-weight-transfer --help` | Show the available subcommands and options. |
| `b2-weight-transfer --version` | Show the CLI version. |
| `make setup` | Build the release CLI from the locked dependency set. |
| `make offline` | Run CLI and simulated SDK tests without B2 credentials. |
| `make test PREFIX="$B2_SAMPLE_ROOT"` | Interrupt and resume a generated 2 GiB upload and ranged pull, verify the bytes and memory budget, and remove the exact test versions. |
| `make demo PREFIX="$B2_SAMPLE_ROOT"` | Build and run the demo from your clone. |

Use a fresh dedicated root for `make test`. It shares the real bucket with anyone using that root. To run a smaller live check, set `TRANSFER_TEST_MIB` to a multiple of 16 between 256 and 8192. The default remains 2048 MiB.

Pass `--prefix` to keep the transfer within your key's scope. Push and demo generate a timestamped root when omitted. Pull and cleanup require the original root. `--jobs` controls concurrent parts and ranges, `--chunk-mib` chooses their size, and `--memory-mib` sets a peak RSS budget. The sample caps effective jobs to fit a 64 MiB reserve and two chunks per worker. SDK and runtime overhead depends on the host.

## Resume

Repeat an interrupted push with the same files, prefix, version, chunk size and data. The SDK checks completed part digests before reusing them. An interrupted pull records complete ranges on disk and reuses them when the manifest, chunk size and destination match. The final SHA-256 detects corrupt ranges before the destination filename is published. Existing staged files are verified before reuse.

## Measurements

The default receive reference is the faster of two parallel downloads into a discard sink, using at most 256 MiB from the largest shard in each probe. Both use the same B2 path and range settings as the staged pull. To compare against the node's measured network capacity, measure download throughput separately on the staging node and pass the rate in Mbit/s with `--ceiling-mbps`. A capacity test can use a different route from the B2 path.

On macOS, `-u` runs the built-in network capacity tool in download-only mode. `-M` bounds the runtime in seconds. Record the download capacity in Mbit/s.

```bash
networkQuality -u -M 20
```

Set `MEASURED_RECEIVE_MBPS` to that measured number. The live test uses this rate for the resumed pull and checks the denominator and percentage in the report it reads back from B2. Omit the override to use the automatic B2 reference.

```bash
TRANSFER_TEST_CEILING_MBPS="$MEASURED_RECEIVE_MBPS" make test PREFIX="$B2_SAMPLE_ROOT"
```

Pull throughput counts new range bytes over the elapsed range staging time, including the disk checkpoint writes. The percentage divides that rate by the receive ceiling. A short or resumed transfer can exceed the earlier probe if conditions change. Cold-start time runs from the staging pull's manifest read through local verification and assembly. Authorization, receive probes and report upload sit outside that interval. Push throughput uses bytes in newly completed files over the push, including hashing. It is an effective completion rate when the SDK reuses earlier parts.

## Use the library

Construct `Config` from the environment, `Layout` for the desired root and model version, and `Limits` for the desired memory and concurrency. Call `Transfer::connect`, then `push`, `measure_receive_ceiling` or `pull` from an async program. `pull` returns the same `TransferReport` structure it writes to B2.

## Exit status

| Code | Meaning |
|---|---|
| 0 | Success |
| 1 | B2 or network operation failed |
| 2 | Invalid arguments or configuration |
| 3 | B2 access denied |
| 4 | Local I/O, memory budget or range streaming failure |
| 5 | Manifest or file integrity failure |
