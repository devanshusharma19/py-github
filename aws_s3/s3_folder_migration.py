import boto3
import logging
import json
import concurrent.futures
import sys
from pathlib import Path
from datetime import datetime, timedelta
from botocore.config import Config
from boto3.s3.transfer import TransferConfig
import hashlib

# ========== CONFIG ==========
FOLDER_PATHS = ["trained_models"]

SOURCE_BUCKET = "crln-cntrxai-prod-archz-gbd-phi-useast1"
DEST_BUCKET = "crln-cntrxai-prod-dataz-gbd-phi-useast1"

LOG_DIR = "/home/ssm-user/devanshu/s3_bucket_migration/logs"
Path(LOG_DIR).mkdir(exist_ok=True)
LOG_FILE = f"{LOG_DIR}/s3_sync_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

# ========== LOGGER ==========
logging.basicConfig(
    filename=LOG_FILE,
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger()


# Console handler
ch = logging.StreamHandler()
ch.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(message)s"))
logger.addHandler(ch)

# ========== BOTO3 CLIENT ==========
boto_config = Config(max_pool_connections=50)
session = boto3.session.Session()
s3 = session.resource("s3", config=boto_config)
src_bucket = s3.Bucket(SOURCE_BUCKET)
dst_bucket = s3.Bucket(DEST_BUCKET)

transfer_config = TransferConfig(use_threads=True, max_concurrency=20)

# ========== CHECKPOINT HELPERS ==========
def get_checkpoint_file(folder):
    """Generate a unique checkpoint file per folder path and bucket pair."""
    safe_name = f"{SOURCE_BUCKET}->{DEST_BUCKET}:{folder}"
    digest = hashlib.md5(safe_name.encode()).hexdigest()[:10]
    return Path(LOG_DIR) / f"s3_sync_checkpoint_{digest}.json"

def load_checkpoint(folder):
    checkpoint_file = get_checkpoint_file(folder)
    if checkpoint_file.exists():
        with open(checkpoint_file, "r") as f:
            return json.load(f)
    return {}

def save_checkpoint(folder, checkpoint):
    checkpoint_file = get_checkpoint_file(folder)
    with open(checkpoint_file, "w") as f:
        json.dump(checkpoint, f)

# ========== HELPERS ==========
def object_exists(bucket, key, size):
    try:
        obj = bucket.Object(key)
        obj.load()
        return obj.content_length == size
    except Exception:
        return False

def copy_object(obj_info):
    key, size = obj_info
    try:
        if object_exists(dst_bucket, key, size):
            return ("skipped", key, size)

        copy_source = {"Bucket": SOURCE_BUCKET, "Key": key}
        dst_bucket.Object(key).copy(copy_source, Config=transfer_config)
        return ("copied", key, size)

    except s3.meta.client.exceptions.InvalidObjectState as e:
        logger.warning(f"Skipped (InvalidObjectState): {key} ({str(e)})")
        return ("skipped", key, size)

    except s3.meta.client.exceptions.ClientError as e:
        error_code = e.response["Error"]["Code"]
        if error_code in ["AccessDenied", "NoSuchKey"]:
            logger.warning(f"Skipped ({error_code}): {key}")
            return ("skipped", key, size)
        else:
            logger.error(f"ClientError on {key}: {e}")
            return ("error", key, size)

    except Exception as e:
        logger.error(f"Unexpected error on {key}: {e}")
        return ("error", key, size)

def process_batch(batch):
    synced = skipped = errors = bytes_copied = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as executor:
        results = executor.map(copy_object, batch)
        for status, key, size in results:
            if status == "copied":
                synced += 1
                bytes_copied += size
            elif status == "skipped":
                skipped += 1
            else:
                errors += 1
    return synced, skipped, bytes_copied, errors

# ========== MAIN SYNC FUNCTION ==========
def sync_multiple_folders(folder_paths, batch_size=1000):
    logger.info("=================== STARTING BATCHED SYNC ===================")
    overall_start_time = datetime.now()

    total_synced = total_skipped = total_bytes = total_errors = 0
    total_scanned = 0

    for folder in folder_paths:
        logger.info(f"--> Syncing folder: {folder}")
        folder_start_time = datetime.now()

        # load checkpoint per folder
        checkpoint = load_checkpoint(folder)
        last_processed_key = checkpoint.get("last_key", None)

        paginator = s3.meta.client.get_paginator("list_objects_v2")
        page_iterator = paginator.paginate(
            Bucket=SOURCE_BUCKET, Prefix=folder, StartAfter=last_processed_key or ""
        )

        # Estimate folder total
        folder_total = 0
        for p in paginator.paginate(Bucket=SOURCE_BUCKET, Prefix=folder):
            folder_total += p.get("KeyCount", 0)
        logger.info(f"Estimated total objects in {folder}: {folder_total}")

        scanned_in_folder = 0
        for page in page_iterator:
            objs = page.get("Contents", [])
            batch = []

            for obj in objs:
                key, size = obj["Key"], obj["Size"]
                batch.append((key, size))
                total_scanned += 1
                scanned_in_folder += 1

                if len(batch) >= batch_size:
                    synced, skipped, bytes_copied, errors = process_batch(batch)
                    total_synced += synced
                    total_skipped += skipped
                    total_bytes += bytes_copied
                    total_errors += errors

                    checkpoint["last_key"] = key
                    save_checkpoint(folder, checkpoint)

                    elapsed = (datetime.now() - folder_start_time).total_seconds()
                    rate = scanned_in_folder / elapsed if elapsed > 0 else 0
                    remaining = folder_total - scanned_in_folder
                    eta = timedelta(seconds=int(remaining / rate)) if rate > 0 else "N/A"

                    logger.info(
                        f"[{folder}] Scanned {scanned_in_folder}/{folder_total} "
                        f"(Global={total_scanned}) "
                        f"(Synced={total_synced}, Skipped={total_skipped}, Errors={total_errors}, "
                        f"Copied={total_bytes/1024/1024/1024:.2f} GiB) "
                        f"Elapsed={timedelta(seconds=int(elapsed))}, ETA={eta}"
                    )
                    batch = []

            # leftover batch
            if batch:
                synced, skipped, bytes_copied, errors = process_batch(batch)
                total_synced += synced
                total_skipped += skipped
                total_bytes += bytes_copied
                total_errors += errors

                checkpoint["last_key"] = batch[-1][0]
                save_checkpoint(folder, checkpoint)

                elapsed = (datetime.now() - folder_start_time).total_seconds()
                rate = scanned_in_folder / elapsed if elapsed > 0 else 0
                remaining = folder_total - scanned_in_folder
                eta = timedelta(seconds=int(remaining / rate)) if rate > 0 else "N/A"

                logger.info(
                    f"[{folder}] Scanned {scanned_in_folder}/{folder_total} "
                    f"(Global={total_scanned}) "
                    f"(Synced={total_synced}, Skipped={total_skipped}, Errors={total_errors}, "
                    f"Copied={total_bytes/1024/1024/1024:.2f} GiB) "
                    f"Elapsed={timedelta(seconds=int(elapsed))}, ETA={eta}"
                )

    overall_duration = datetime.now() - overall_start_time
    logger.info("=================== SYNC COMPLETED ===================")
    logger.info(f"Total Duration         : {overall_duration}")
    logger.info(f"Total Files Synced     : {total_synced}")
    logger.info(f"Total Files Skipped    : {total_skipped}")
    logger.info(f"Total Errors           : {total_errors}")
    logger.info(f"Total Transferred      : {total_bytes/1024/1024/1024:.2f} GiB")

# ========== RUN ==========
if __name__ == "__main__":
    if len(sys.argv) > 1:
        folders = sys.argv[1:]
        logger.info(f"Using folder paths from arguments: {folders}")
    else:
        folders = FOLDER_PATHS
        logger.info(f"No arguments provided, using default folder paths: {folders}")

    sync_multiple_folders(folders)
