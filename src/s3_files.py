"""Small S3 helpers shared by both halves of the Glue job."""
from __future__ import annotations

import json
from typing import Any

import boto3
from botocore.exceptions import ClientError


def bucket_and_key(uri: str) -> tuple[str, str]:
    bucket, key = uri.replace("s3://", "", 1).split("/", 1)
    return bucket, key


def write_json(uri: str, payload: Any) -> None:
    bucket, key = bucket_and_key(uri)
    boto3.client("s3").put_object(Bucket=bucket, Key=key, Body=json.dumps(payload).encode("utf-8"),
                                  ContentType="application/json")


def read_json(uri: str) -> Any:
    """The parsed file, or None when it does not exist or cannot be read."""
    bucket, key = bucket_and_key(uri)
    try:
        return json.loads(boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8"))
    except ClientError as error:
        if error.response.get("Error", {}).get("Code") not in {"NoSuchKey", "404", "NotFound"}:
            print(f"WARNING: could not read {key}: {error}")
    except ValueError as error:
        print(f"WARNING: {key} is not valid JSON: {error}")
    return None


def categories_uri(args: dict) -> str:
    return f"{args['CATEGORY_REF_PATH'].rstrip('/')}/youtube_categories.json"


def read_categories(args: dict) -> dict[int, str]:
    return {int(row["category_id"]): row["category_title"] for row in read_json(categories_uri(args)) or []}


def category_name(lookup: dict[int, str]):
    """Name for category_id. Unknown ids stay visible instead of being dropped.

    About 30 names go into the plan as a literal map. A small DataFrame and a
    join would do the same, but createDataFrame imports pandas on the driver,
    which cost about 10 seconds on a fresh Glue machine."""
    from pyspark.sql import functions as F

    unknown = F.concat(F.lit("Unknown ("), F.col("category_id").cast("string"), F.lit(")"))
    if not lookup:
        return unknown
    names = F.create_map(*[F.lit(value) for pair in sorted(lookup.items()) for value in pair])
    return F.coalesce(names[F.col("category_id").cast("int")], unknown)
