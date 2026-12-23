"""The one Glue job of the pipeline: Bronze -> Silver -> Gold in a single Spark session.

Until version 3.0 Silver and Gold were two Glue jobs. Each one had to start its
own machines, Python environment and Spark, and that start took longer than the
work itself. Now Spark starts once. The quality gate still sits in the middle:
when a file is blocked, the job writes its report and stops before Silver.

Glue hands over its machines one after the other. The first one (the driver) is
ready early, but the wait for the second one (the executor) was 10 to 75 seconds.
The driver has 4 cores and 16 GB, enough for the files of this project, so a
small run works on the driver alone and does not wait. A large run still uses
the whole cluster.
"""
from __future__ import annotations

import sys
import time

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark import SparkConf
from pyspark.context import SparkContext

import bronze_to_silver
import silver_to_gold
from s3_files import fits_one_machine

ARGUMENTS = [
    "JOB_NAME", "RUN_ID", "BRONZE_PATH", "BRONZE_FILE", "SILVER_PATH", "QUARANTINE_PATH", "DQ_REPORT_PATH",
    "DQ_REPORT_KEY", "CATEGORY_REF_PATH", "YOUTUBE_API_KEY_SECRET_NAME", "MIN_DQ_PASS_RATE", "GOLD_PATH",
    "DIM_VIDEO_PATH", "GOLD_EXPORT_PATH", "WATERMARK_PATH", "INCREMENTAL_MODE",
    "ONE_MACHINE_LIMIT_MB",
]


def spark_conf(args: dict) -> SparkConf:
    conf = SparkConf()
    if fits_one_machine(args):
        conf.setMaster("local[*]")
        # Glue's own S3 committer (magicv2) finishes its uploads only when there is an
        # executor. Without one it reports success and leaves no file behind.
        conf.set("spark.hadoop.fs.s3a.committer.name", "file")
    return conf


def main() -> None:
    args = getResolvedOptions(sys.argv, ARGUMENTS)
    # Glue refuses an empty argument, so the daily run over every file says "all".
    if args["BRONZE_FILE"].strip() == "all":
        args["BRONZE_FILE"] = ""
    glue_context = GlueContext(SparkContext.getOrCreate(spark_conf(args)))
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)
    spark = glue_context.spark_session

    started = time.time()
    report = bronze_to_silver.run(spark, args)
    print(f"TIMING bronze_to_silver {time.time() - started:.1f}s")

    if report["pass"]:
        started = time.time()
        silver_to_gold.run(spark, args)
        print(f"TIMING silver_to_gold {time.time() - started:.1f}s")
    else:
        print("DATA QUALITY GATE: file blocked. Silver, Gold and Redshift stay unchanged.")
    job.commit()


main()
