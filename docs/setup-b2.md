# Set up Backblaze B2

Use one private bucket and one scoped key. Backblaze documents how to [create a bucket](https://www.backblaze.com/docs/cloud-storage-create-and-manage-buckets), [create application keys](https://www.backblaze.com/docs/cloud-storage-create-and-manage-app-keys) and [install the B2 CLI](https://www.backblaze.com/docs/cloud-storage-command-line-tools).

Choose a fresh prefix before creating the key. Save the value and export it again in new terminals where you run the sample.

```bash
export B2_SAMPLE_ROOT="b2-rust-high-throughput-transfer/$(date -u +%Y%m%dT%H%M%SZ)/"
```

**Keys work only for the root prefix they were created for.** Changing `B2_SAMPLE_ROOT` requires a key scoped to the new root.

## Keys

| Variables | Capabilities | Bucket | File name prefix | Use |
|---|---|---|---|---|
| `B2_APPLICATION_KEY_ID`, `B2_APPLICATION_KEY` | `listBuckets,listFiles,readFiles,writeFiles,deleteFiles` | Your private bucket | The value of `$B2_SAMPLE_ROOT` | Resolve the named bucket, list weights and parts, read and upload weights and reports, remove exact demo versions |

Copy `.env.example` to `.env` in the directory where you run the sample, or export the same variables. Set `B2_BUCKET_NAME` to your bucket and `B2_REGION` to the region segment in its S3 endpoint. The sample uses the region as a report label and the SDK uses the native endpoints from B2 authorization.

## Web console

Create the bucket as **Private**. In **Application Keys**, choose **Add a New Application Key** and enter the following values.

| Field | Value |
|---|---|
| App key name | `weight-transfer` |
| Allow Access to Bucket(s) | Your private bucket |
| Allow List All Bucket Names | Off |
| Access type | Read and Write |
| File name prefix | Your exact `B2_SAMPLE_ROOT` value |
| Duration (seconds) | Optional expiration |

Copy the key ID and secret when the console displays them. The console's **Read and Write** preset can grant additional capabilities. Use the CLI below for the exact set in the table and `b2 key list --long` to verify the key's scope.

## B2 CLI

Use the master application key for these setup commands only. Find it under **Application Keys → Master Application Key**. Keep the original master key if you have it. Generating a new one invalidates the previous one.

In a fresh terminal with the sample's key variables unset, export your chosen `B2_SAMPLE_ROOT`. The CLI prompts for the master key ID and secret, keeping them out of shell history.

```bash
b2 account authorize
```

Set `B2_BUCKET_NAME` to your chosen bucket name. Run the create command only when provisioning a new private bucket.

```bash
b2 bucket create "$B2_BUCKET_NAME" allPrivate
```

Create the scoped sample key for that bucket. Save its printed key ID and secret directly in `.env`.

```bash
b2 key create --bucket "$B2_BUCKET_NAME" --name-prefix "$B2_SAMPLE_ROOT" weight-transfer listBuckets,listFiles,readFiles,writeFiles,deleteFiles
```

Confirm the bucket, prefix and capabilities. Then remove cached master-key authorization from the B2 CLI.

```bash
b2 key list --long
b2 account clear
```

## If it does not work

| What you see | Likely cause | What to do |
|---|---|---|
| `AccessDenied` for a prefix | The key has a different bucket, prefix or capability set | Compare the prefix in the error with the key's scope and export the matching `B2_SAMPLE_ROOT` |
| `AccessDenied` during authorization | The key is expired, mistyped or paired with the wrong key ID | Copy the key ID and secret from the same scoped key |
| `Missing B2_APPLICATION_KEY_ID` or another `Missing B2_…` message | The command's environment or current directory lacks configuration | Fill in `.env` in the current directory or export the four required variables |
| B2 CLI uses the sample key during setup | The sample's key variables are exported | Open a new terminal without those variables before authorizing |
| Staging disk operation failed | Space or permissions prevent a checkpoint or ready file write | Check the destination, then retry with the same prefix and destination |
