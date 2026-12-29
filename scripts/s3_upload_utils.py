
import boto3
from pathlib import Path

s3 = boto3.client("s3")


def upload_parquet_dataset(
    bucket_name,
    local_dir,
    s3_prefix
):
    local_dir = Path(local_dir)

    if not local_dir.exists():
        raise FileNotFoundError(
            f"Dataset directory not found: {local_dir}"
        )

    parquet_files = sorted(
        local_dir.glob("*.parquet")
    )

    if not parquet_files:
        raise FileNotFoundError(
            f"No Parquet files found in {local_dir}"
        )

    # Delete existing objects under this dataset prefix.
    paginator = s3.get_paginator("list_objects_v2")

    deleted_count = 0

    for page in paginator.paginate(
        Bucket=bucket_name,
        Prefix=s3_prefix
    ):
        objects = [
            {"Key": obj["Key"]}
            for obj in page.get("Contents", [])
        ]

        if not objects:
            continue

        response = s3.delete_objects(
            Bucket=bucket_name,
            Delete={"Objects": objects}
        )

        errors = response.get("Errors", [])

        if errors:
            raise RuntimeError(
                f"S3 deletion failed: {errors}"
            )

        deleted_count += len(objects)

    print(f"Deleted {deleted_count} existing objects.")

    # Upload all Parquet files with stable names.
    for index, file in enumerate(parquet_files):

        if len(parquet_files) == 1:
            filename = "data.parquet"
        else:
            filename = f"part-{index:05d}.parquet"

        s3_key = s3_prefix + filename

        s3.upload_file(
            str(file),
            bucket_name,
            s3_key
        )

        print(f"Uploaded: {s3_key}")

    print("\nUpload completed!")
    print("Total Parquet files:", len(parquet_files))
