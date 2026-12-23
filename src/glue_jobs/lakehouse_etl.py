"""The one Glue job of the pipeline: Bronze -> Silver -> Gold in a single Spark session.

Until version 3.0 Silver and Gold were two Glue jobs. Each one had to start its
own machines, Python environment and Spark, and that start took longer than the
work itself. Now Spark starts once. The quality gate still sits in the middle:
when a file is blocked, the job writes its report and stops before Silver.
"""
from __future__ import annotations

import sys
import time

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

import bronze_to_silver
import silver_to_gold

ARGUMENTS = [
    "JOB_NAME", "RUN_ID", "BRONZE_PATH", "BRONZE_FILE", "SILVER_PATH", "QUARANTINE_PATH", "DQ_REPORT_PATH",
    "DQ_REPORT_KEY", "CATEGORY_REF_PATH", "YOUTUBE_API_KEY_SECRET_NAME", "MIN_DQ_PASS_RATE", "GOLD_PATH",
    "DIM_VIDEO_PATH", "GOLD_EXPORT_PATH", "WATERMARK_PATH", "INCREMENTAL_MODE",
]


def main() -> None:
    args = getResolvedOptions(sys.argv, ARGUMENTS)
    glue_context = GlueContext(SparkContext.getOrCreate())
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
