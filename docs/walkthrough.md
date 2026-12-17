# Walkthrough

## 1. Set up

Create the bucket and scoped key using [B2 setup](setup-b2.md). From your clone, keep `B2_SAMPLE_ROOT` exported and provide the required variables in `.env` or the environment.

```bash
make setup
```

**Expected:**

- `target/release/b2-weight-transfer` exists.

## 2. Publish three small example shards

The push publishes the example files and a manifest under a single model version. Rerunning after an interruption uses the same source files and prefix.

```bash
target/release/b2-weight-transfer push --prefix "$B2_SAMPLE_ROOT" --model walkthrough --version v1 examples/shard-a.txt examples/shard-b.txt examples/shard-c.txt
```

**Expected:**

**In the terminal**

- The transfer shows progress through all three shard names and reports push throughput.

**In B2**

- Under `weights/walkthrough/v1/` in your root, you see all three shards and a `manifest.json` with a size and SHA-256 for each one.

## 3. Stage the model locally

The pull measures the current machine's B2 receive rate, then downloads the weights to `.local/walkthrough`. Set `--destination` to a directory on your mounted NVMe volume when staging on a GPU node.

```bash
target/release/b2-weight-transfer pull --prefix "$B2_SAMPLE_ROOT" --model walkthrough --version v1 --host walkthrough-node --destination .local/walkthrough
```

**Expected:**

**On disk**

- `.local/walkthrough` contains the three ready shards.

**In the terminal**

- The pull reports verified files, throughput, the measured receive rate percentage, cold-start time and peak RSS.

**In B2**

- `weights/walkthrough/v1/transfer-reports/walkthrough-node.json` under the same root records all three verified files and the measurements.

## 4. Check the bytes

Compare each staged file with its committed input.

```bash
cmp examples/shard-a.txt .local/walkthrough/shard-a.txt
cmp examples/shard-b.txt .local/walkthrough/shard-b.txt
cmp examples/shard-c.txt .local/walkthrough/shard-c.txt
```

**Expected:**

- All three comparisons exit successfully and print nothing.

## 5. Keep or remove the example

Keep the report if you want to compare future runs. To remove the walkthrough, use the B2 web console within your root prefix and delete the versions for the three shard names, `manifest.json` and `transfer-reports/walkthrough-node.json` under `weights/walkthrough/v1/`. Remove `.local/walkthrough` only if you no longer need the local copies.

**Expected:**

- The exact walkthrough keys you selected disappear from the B2 listing.
