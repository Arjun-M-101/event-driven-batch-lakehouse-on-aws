#!/usr/bin/env python3
"""Check a live deployment from upload to dbt mart. Takes about 12 minutes.

  python scripts/e2e_check.py --bucket <lakehouse bucket>

It uploads three small made-up files for JP, MX and KR (the demo data is US and
IN), waits for the real pipeline each time, and checks what arrived:
  1. a good file reaches Silver, Gold, Redshift and the dbt mart
  2. a renamed video gets two SCD Type 2 versions
  3. a bad file is stopped and nothing of it reaches Silver (you get one e-mail)
  4. a second country is added without touching the first
Afterwards it deletes its own files and Silver rows. The next pipeline run
rebuilds Gold and Redshift without them.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import os
import sys
import time
from datetime import datetime, timezone

import boto3

PROJECT = "youtube-lakehouse"
DATABASE = "youtube_lakehouse"
COLUMNS = ["video_id", "trending_date", "title", "channel_title", "category_id", "publish_time", "tags", "views",
           "likes", "dislikes", "comment_count", "thumbnail_link", "comments_disabled", "ratings_disabled",
           "video_error_or_removed", "description"]
CHECK_REGIONS = ("JP", "KR", "MX")
RESULTS: list[tuple[bool, str, str]] = []


def make_csv(region: str, days=("17.14.11", "17.15.11"), bad: bool = False) -> str:
    """Ten videos a day. Video 0 is renamed on the second day. In a bad file 6 of 10 view counts are text."""
    out = io.StringIO()
    writer = csv.DictWriter(out, COLUMNS)
    writer.writeheader()
    for day_number, day in enumerate(days):
        for n in range(10):
            writer.writerow({
                "video_id": f"check{region}{n:04d}", "trending_date": day,
                "title": ("New title" if day_number else "Old title") if n == 0 else f"Video {n}",
                "channel_title": "Check channel", "category_id": 24 if n % 2 else 10,
                "publish_time": "2017-11-13T17:13:01.000Z", "tags": "check",
                "views": "not a number" if bad and n < 6 else 1000 * (n + 1) + day_number, "likes": 50, "dislikes": 1,
                "comment_count": 10, "thumbnail_link": "none", "comments_disabled": "False",
                "ratings_disabled": "False", "video_error_or_removed": "False", "description": "live check"})
    return out.getvalue()


def check(name: str, passed: bool, detail: str = "") -> None:
    RESULTS.append((bool(passed), name, detail))
    print(f"[{'PASS' if passed else 'FAIL'}] {name}" + (f" - {detail}" if detail else ""), flush=True)


class Live:
    def __init__(self, bucket: str, region: str):
        session = boto3.Session(region_name=region)
        self.bucket, self.region = bucket, region
        self.s3, self.sfn = session.client("s3"), session.client("stepfunctions")
        self.athena, self.redshift = session.client("athena"), session.client("redshift-data")
        self.secrets, self.codebuild = session.client("secretsmanager"), session.client("codebuild")
        machines = self.sfn.get_paginator("list_state_machines").paginate().search("stateMachines[]")
        self.machine = next(m["stateMachineArn"] for m in machines if m["name"] == f"{PROJECT}-batch-pipeline")

    def run_file(self, name: str, body: str, minutes: int = 25) -> dict:
        key, started = f"bronze/youtube/{name}", datetime.now(timezone.utc)
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=body.encode())
        print(f"Uploaded {name}; waiting for the pipeline...", flush=True)
        deadline, arn = time.time() + minutes * 60, None
        while time.time() < deadline:
            if arn is None:
                for item in self.sfn.list_executions(stateMachineArn=self.machine, maxResults=10)["executions"]:
                    detail = self.sfn.describe_execution(executionArn=item["executionArn"])
                    if (item["startDate"] - started).total_seconds() > -5 and \
                            json.loads(detail["input"]).get("triggeredKey") == key:
                        arn = item["executionArn"]
            else:
                run = self.sfn.describe_execution(executionArn=arn)
                if run["status"] != "RUNNING":
                    return run
            time.sleep(15)
        raise TimeoutError(f"no finished run for {name} after {minutes} minutes")

    def report(self, run: dict) -> dict:
        key = f"dq-reports/bronze-to-silver/{run['name']}.json"
        return json.loads(self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read())

    def new_quarantine_files(self, since: datetime) -> int:
        pages = self.s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix="quarantine/youtube/quarantine_reason=")
        return sum(item["LastModified"] >= since and item["Key"].endswith(".parquet")
                   for page in pages for item in page.get("Contents", []))

    def lake(self, sql: str) -> list[list[str]]:
        query = self.athena.start_query_execution(
            QueryString=sql, WorkGroup=f"{PROJECT}-detail", QueryExecutionContext={"Database": DATABASE})["QueryExecutionId"]
        while True:
            status = self.athena.get_query_execution(QueryExecutionId=query)["QueryExecution"]["Status"]
            if status["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            time.sleep(2)
        if status["State"] != "SUCCEEDED":
            raise RuntimeError(f"Athena: {status.get('StateChangeReason')}")
        if not sql.lstrip().upper().startswith("SELECT"):
            return []
        rows = self.athena.get_query_results(QueryExecutionId=query)["ResultSet"]["Rows"][1:]
        return [[cell.get("VarCharValue") for cell in row["Data"]] for row in rows]

    def warehouse(self, sql: str) -> list[list]:
        secret = self.secrets.describe_secret(SecretId=f"{PROJECT}-redshift-credentials")["ARN"]
        query = self.redshift.execute_statement(WorkgroupName=f"{PROJECT}-wg", Database=DATABASE,
                                                SecretArn=secret, Sql=sql)["Id"]
        while True:
            state = self.redshift.describe_statement(Id=query)
            if state["Status"] in ("FINISHED", "FAILED", "ABORTED"):
                break
            time.sleep(2)
        if state["Status"] != "FINISHED":
            raise RuntimeError(f"Redshift: {state.get('Error')}")
        return [[next(iter(cell.values())) for cell in row]
                for row in self.redshift.get_statement_result(Id=query)["Records"]]

    def build_docs(self) -> None:
        """dbt docs once per deployment, so no normal run has to wait for them."""
        self.codebuild.start_build(projectName=f"{PROJECT}-dbt", environmentVariablesOverride=[
            {"name": "BUILD_DOCS", "value": "true", "type": "PLAINTEXT"}])
        print("Started a separate dbt build that also publishes the documentation page.")

    def check_files(self) -> list[str]:
        keys = [item["Key"] for page in self.s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix="bronze/youtube/") for item in page.get("Contents", [])]
        mine = [key for key in keys if key.rsplit("/", 1)[-1][:2].upper() in CHECK_REGIONS]
        real = [key for key in mine if not key.endswith("_live_check.csv")]
        if real:
            sys.exit(f"Stopped: {real} is real data for a country this check uses, so nothing was changed.")
        return mine

    def clean_up(self) -> None:
        for key in self.check_files():
            self.s3.delete_object(Bucket=self.bucket, Key=key)
        regions = ", ".join(f"'{name}'" for name in CHECK_REGIONS)
        self.lake(f"DELETE FROM silver_videos WHERE region IN ({regions})")
        print("Removed the check files and their Silver rows.")


def run_seconds(run: dict) -> int:
    return round((run["stopDate"] - run["startDate"]).total_seconds())


def run_checks(live: Live) -> None:
    good = live.run_file("JPvideos_live_check.csv", make_csv("JP"))
    check("Good file: pipeline succeeded", good["status"] == "SUCCEEDED", f"{good['status']} in {run_seconds(good)} s")
    rows = live.lake("SELECT COUNT(*) FROM silver_videos WHERE region = 'JP'")
    check("Silver (Iceberg) has the 20 rows", rows == [["20"]], str(rows))
    versions = live.lake("SELECT version, title, CAST(effective_from AS varchar), CAST(effective_to AS varchar), is_current "
                         "FROM gold_dim_video WHERE video_id = 'checkJP0000' ORDER BY version")
    check("SCD Type 2: the renamed video has two versions", versions == [
        ["1", "Old title", "2017-11-14", "2017-11-14", "false"], ["2", "New title", "2017-11-15", None, "true"]],
        str(versions))
    gold = live.warehouse("SELECT COUNT(*), SUM(video_count) FROM gold.category_daily_summary WHERE region = 'JP'")
    check("Redshift Gold has 4 rows for 20 videos", [[int(v) for v in row] for row in gold] == [[4, 20]], str(gold))
    mart = live.warehouse("SELECT COUNT(*) FROM marts_marts.fct_category_daily_performance "
                          "WHERE region = 'JP' AND engagement_rate > 0")
    check("dbt mart was built inside the VPC", int(mart[0][0]) == 4, str(mart))

    bad = live.run_file("MXvideos_live_check.csv", make_csv("MX", bad=True))
    report = live.report(bad)
    check("Bad file: pipeline stopped", bad["status"] == "FAILED", bad["status"])
    check("Bad file: the quality gate stopped it", report["pass"] is False, f"valid rows {report['validity_rate']:.0%}")
    rows = live.lake("SELECT COUNT(*) FROM silver_videos WHERE region = 'MX'")
    check("Bad file: nothing reached Silver", report["silver_written"] is False and rows == [["0"]], str(rows))
    files = live.new_quarantine_files(bad["startDate"])
    check("Bad file: its rejected rows are kept in quarantine", files > 0, f"{files} new file(s)")

    second = live.run_file("KRvideos_live_check.csv", make_csv("KR"))
    check("Second country: pipeline succeeded", second["status"] == "SUCCEEDED", f"{second['status']} in {run_seconds(second)} s")
    gold = live.warehouse("SELECT region, SUM(video_count) FROM gold.category_daily_summary "
                          "WHERE region IN ('JP', 'KR', 'MX') GROUP BY region ORDER BY region")
    check("Second country: both are in Redshift, the bad one is not",
          [[name, int(count)] for name, count in gold] == [["JP", 20], ["KR", 20]], str(gold))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--region", default="ap-south-1")
    args = parser.parse_args()
    live = Live(args.bucket, args.region)
    live.check_files()
    try:
        run_checks(live)
    except Exception as error:  # report what already passed, then fail
        check("The check ran to the end", False, repr(error)[:300])
    finally:
        live.clean_up()
        live.build_docs()
    passed = sum(ok for ok, _, _ in RESULTS)
    print(f"\n{passed} of {len(RESULTS)} checks passed")
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write("## Live check\n\n| Result | Check | Detail |\n|---|---|---|\n")
            handle.writelines(f"| {'PASS' if ok else 'FAIL'} | {name} | {detail[:80]} |\n" for ok, name, detail in RESULTS)
    return 0 if passed == len(RESULTS) else 1


if __name__ == "__main__":
    sys.exit(main())
