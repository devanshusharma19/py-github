# S3 Folder Migration Utility

This script (`s3_folder_migration.py`) is used to batch copy folders from one AWS S3 bucket to another, with checkpointing, logging, and multi-threaded performance.

## Requirements

You need the following Python libraries:

- boto3
- botocore

You can install them using pip:

```bash
pip install boto3 botocore
```

## Usage

1. **Configure AWS Credentials:**
	- Ensure your AWS credentials are set up (via `~/.aws/credentials`, environment variables, or IAM role).

2. **Edit the script if needed:**
	- By default, the script copies the `trained_models` folder from the source to the destination bucket. You can change the `FOLDER_PATHS`, `SOURCE_BUCKET`, and `DEST_BUCKET` variables at the top of the script as needed.

3. **Run the script:**

To sync the default folders:

```bash
python s3_folder_migration.py
```

To sync specific folders (override default):

```bash
python s3_folder_migration.py folder1 folder2 ...
```

## Logging & Checkpoints

- Logs are written to the directory specified by `LOG_DIR` in the script (default: `/home/ssm-user/devanshu/s3_bucket_migration/logs`).
- Checkpoint files are created per folder to allow resuming interrupted syncs.

## Notes

- The script uses multi-threading for faster transfers.
- Make sure you have sufficient permissions for both source and destination buckets.
