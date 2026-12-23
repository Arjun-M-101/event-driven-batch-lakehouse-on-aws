# 📊 Event-Driven Batch Lakehouse on AWS

> **License:** © 2026 Arjun M. All rights reserved. Published for viewing and evaluation only, see [LICENSE](LICENSE).

## 🚀 Overview

<p align="justify">This is the AWS-native rebuild of my earlier local YouTube data engineering project (Airflow + Spark + Postgres + Streamlit - see <a href="https://github.com/Arjun-M-101/Youtube_DE_Project">that repo</a> for the local version). Where the local version proved the Medallion Architecture on a single machine, this version proves the same design as real managed cloud infrastructure: event-driven ingestion, a serverless orchestrator, distributed Spark ETL on AWS Glue, an explicit data-quality gate, a private serverless warehouse, and a BI layer - all defined as code and torn down when not in use.</p>

<p align="justify">It ingests the <a href="https://www.kaggle.com/datasets/datasnaek/youtube-new">Kaggle &quot;YouTube Trending Video&quot; dataset</a> (multi-region CSV exports: US, IN, and optionally GB/CA/DE/FR/etc.), cleans and validates it, quarantines anything that doesn't meet quality rules, aggregates it into daily category/region summaries, loads it into a warehouse, and publishes a QuickSight dashboard on top.</p>

## 🏗️ Architecture

> **Version status.** The code on this branch is the December 2026 upgrade: Silver on Iceberg, SCD Type 2 history, dbt as a private pipeline step, cost limits and one-click deployment. It is tested locally on Spark and Iceberg with the full US and India files. The diagrams and screenshots below are still from the earlier deployed version and will be replaced after the next AWS run.

![AWS architecture diagram](screenshots/AWS_Architecture_Diagram-Dark.png)

<p align="justify"><em>Architecture diagram extracted with the help of an AI LLM (ChatGPT) from my description of the deployed design, then checked by me against the Terraform code. If the picture and the code ever differ, the code in <code>terraform/</code> and <code>step_functions/</code> is the source of truth.</em></p>

**Batch pipeline flowchart** (drawn by me in draw.io): steps 1 to 10, from the S3 upload to the dashboard; a bad file ends in an SNS alert and `PipelineFailed`.

![Event-driven batch pipeline flowchart](screenshots/AWS_Event-Driven_Batch_Pipeline_Flowchart.png)

<p align="justify">A daily <strong>EventBridge Scheduler</strong> run also fires the same state machine with an empty <code>triggeredKey</code>, so Bronze → Silver reprocesses every file under <code>bronze/youtube/</code> as a backstop even if no new file lands that day. Each file is judged on its own, so one bad file cannot hide behind good ones.</p>

## ✅ Every AWS service this project actually uses

<p align="justify">Confirmed directly against the Terraform source - nothing here is aspirational, all of it is provisioned:</p>

| Service | Resource(s) in this repo | Role |
|---|---|---|
| **S3** | `s3.tf` | Bronze/Silver/Gold/Quarantine/DQ-reports/Control data lake, versioned, encrypted, public access blocked |
| **Lambda** | `lambda.tf` | Thin S3-event trigger - starts Step Functions, does no data processing |
| **Step Functions** | `step_functions.tf`, `step_functions/state_machine.json` | Orchestration: Glue → quality gate → Glue → dbt, retries, two-hour limit, failure e-mail |
| **Glue (Spark ETL)** | `glue.tf` - `bronze-to-silver`, `silver-to-gold` jobs (Glue 5.1, G.1X workers) | Validate, deduplicate, aggregate, and keep the SCD Type 2 video history. Optional incremental mode with one watermark per region |
| **Glue Data Catalog + Apache Iceberg** | `glue.tf`, `src/lakehouse_tables.py` | Three Iceberg tables: `silver_videos`, `gold_category_daily_summary`, `gold_dim_video`. The jobs create and update them, so there is no crawler |
| **Redshift Serverless** | `redshift.tf` - private, 3 AZs | Gold warehouse. Loaded through a stage table in one transaction. A daily RPU-hour limit stops runaway cost |
| **Athena** | `athena.tf` - `youtube-lakehouse-detail` workgroup, 5 saved queries | Per-video detail, title history, point-in-time join, Iceberg snapshots |
| **QuickSight** | `quicksight.tf` - VPC connection, Redshift data source, `category-daily-performance` dataset | BI dashboard on Gold |
| **SNS** | `sns.tf` | Pipeline/DQ failure alerts |
| **CloudWatch** | `monitoring.tf` | Logs, one dashboard, alarms for a hung pipeline and a failed trigger |
| **EventBridge Scheduler** | `eventbridge.tf` | Daily backstop trigger |
| **Secrets Manager** | `iam.tf` - `youtube-lakehouse-youtube-data-api-key`, `youtube-lakehouse-redshift-credentials` | YouTube API key + Redshift credentials |
| **CodeBuild + dbt** | `dbt.tf`, `dbt_project/` | Last step of every run: seed, models, 29 tests and docs, inside the VPC with no internet access |
| **GitHub Actions** | `.github/workflows/` | CI on every push. Deploy: tests → plan → approval → apply → live check. Destroy: one click. Signs in with OIDC, so no AWS key is stored |

## 📂 Project Structure

```
event-driven-batch-lakehouse-on-aws/
│
├── src/
│   ├── glue_jobs/
│   │   ├── bronze_to_silver.py     # Validate, clean, dedupe, DQ report, quarantine
│   │   └── silver_to_gold.py       # Aggregate + load into Redshift (JDBC)
│   ├── lambda/
│   │   └── trigger_pipeline.py     # Thin S3-event → Step Functions starter
│   ├── transform_logic.py          # Pure, unit-testable validation/aggregation logic
│   ├── lakehouse_tables.py         # Iceberg tables and the SCD Type 2 MERGE
│   ├── api_client.py               # YouTube Data API v3 client (retry/backoff)
│   └── category_enrichment.py      # Parses category API responses
│
├── step_functions/
│   └── state_machine.json          # Orchestrator definition (source of truth)
│
├── terraform/                      # All infrastructure as code
│   ├── s3.tf, networking.tf, iam.tf
│   ├── lambda.tf, glue.tf, step_functions.tf, eventbridge.tf
│   ├── redshift.tf, athena.tf, quicksight.tf, sns.tf
│   ├── dbt.tf, monitoring.tf
│   └── terraform.tfvars.example    # Template - copy, never commit the real file
│
├── scripts/
│   ├── build_dbt_bundle.sh         # Packs Python + dbt + this project so dbt runs without internet
│   └── e2e_check.py                # Live check: upload → gate → Iceberg → SCD2 → Redshift → dbt mart
│
├── bootstrap/
│   └── github-oidc.yaml            # One-time: state bucket, GitHub sign-in roles, monthly budget
│
├── dbt_project/                    # Warehouse-side tests on Gold
│
├── tests/                          # pytest - runs with no AWS account needed
│   ├── test_transform_logic.py
│   ├── test_glue_jobs_spark.py     # Runs both Glue scripts on real Spark and real Iceberg
│   ├── test_api_client.py
│   ├── test_category_enrichment.py
│   └── test_trigger_pipeline.py
│
├── reference/
│   └── youtube_categories.json     # Fallback category reference
│
├── sample_data/                    # Kaggle CSVs go here (gitignored - see below)
│
├── docs/
│   ├── ARCHITECTURE.md
│   └── PRODUCTION_DEPLOYMENT.md
│
├── screenshots/                    # Dashboard + pipeline proof (see below)
├── .github/workflows/              # ci.yml, deploy.yml, destroy.yml
├── requirements.txt / requirements-spark.txt / requirements-dbt.txt
└── LICENSE                         # All rights reserved (view and evaluate only)

```

## 🛠️ Prerequisites

- AWS account with billing alert configured (this project is designed to run for a few dollars and be torn down - see [Teardown](#-teardown--cost-control))
- AWS CLI v2, configured with credentials that can create IAM/S3/Glue/Redshift/QuickSight/Step Functions resources
- Terraform ≥ 1.10 only if you deploy from your own machine; GitHub Actions brings its own
- Python 3.11+ (matches Glue 5.1's Python runtime)
- Optional: a YouTube Data API v3 key ([console.cloud.google.com](https://console.cloud.google.com) → enable "YouTube Data API v3" → create credentials)
- Optional: a QuickSight account in **Enterprise** edition (VPC connections need it) and your QuickSight user ARN. Without the ARN everything except QuickSight is deployed
- Git and a GitHub account (see the push section below if this is your first time)

## 🔀 First time: push this project to GitHub

<p align="justify">Do this once, before or after deploying - it's independent of AWS.</p>

```bash
cd event-driven-batch-lakehouse-on-aws
git init
git add .
git status                     # confirm no .tfstate, .venv/, tfvars, or credentials are staged - see the security section below
git commit -m "Initial commit: YouTube Lakehouse AWS data engineering project"

```

<p align="justify">Create a new <strong>empty</strong> repository at <a href="https://github.com/new">github.com/new</a> - name it <code>event-driven-batch-lakehouse-on-aws</code>, leave "Add a README/.gitignore/license" <strong>unchecked</strong> since you already have all three locally. Then:</p>

```bash
git remote add origin https://github.com/<your-username>/event-driven-batch-lakehouse-on-aws.git
git branch -M main
git push -u origin main

```

<p align="justify">If GitHub rejects your password over HTTPS, generate a Personal Access Token (GitHub → Settings → Developer settings → Personal access tokens) and use that in place of the password, or run <code>gh auth login</code> if you have the GitHub CLI installed.</p>

<p align="justify">Every push after this is just <code>git add . &amp;&amp; git commit -m "..." &amp;&amp; git push</code>.</p>

## ⚙️ Setup Instructions

### 1. Clone and set up Python

```bash
git clone https://github.com/<your-username>/event-driven-batch-lakehouse-on-aws.git
cd event-driven-batch-lakehouse-on-aws
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

```

### 2. Run the unit tests first (no AWS needed)

```bash
pytest tests/ -v

```

<p align="justify">These exercise validation rules, region resolution, deduplication, schema drift detection, the DQ report formula, API retry/backoff, category-response parsing, and the Lambda trigger - all without touching AWS. Green tests here catch most logic bugs before they cost you a <code>terraform apply</code>.</p>

### 3. One-time AWS and GitHub setup

<p align="justify">Deploy <code>bootstrap/github-oidc.yaml</code> once in CloudFormation. It makes the Terraform state bucket, two GitHub sign-in roles and a monthly budget. Then create a GitHub environment called <code>aws</code> with yourself as required reviewer, and add the repository secrets <code>AWS_ACCOUNT_ID</code> and <code>ALERT_EMAIL</code> (optional: <code>QUICKSIGHT_USER_ARN</code>, <code>YOUTUBE_API_KEY</code>). Every click is in <a href="docs/PRODUCTION_DEPLOYMENT.md">docs/PRODUCTION_DEPLOYMENT.md</a>.</p>

### 4. Deploy

<p align="justify">GitHub → <strong>Actions → Deploy → Run workflow</strong>. It runs the tests, shows the Terraform plan, waits for your approval, applies exactly that plan, and then checks the live pipeline from upload to dbt mart. Confirm the SNS e-mail when it arrives, or failure alerts will not reach you.</p>

### 5. Load the real data

<p align="justify">Download the CSVs from <a href="https://www.kaggle.com/datasets/datasnaek/youtube-new">Kaggle &quot;YouTube Trending Video&quot; dataset</a> and upload them one at a time. <strong>Keep the original filenames</strong>: the region comes from the first two letters.</p>

```bash
aws s3 cp sample_data/USvideos.csv s3://<bucket>/bronze/youtube/
aws s3 cp sample_data/INvideos.csv s3://<bucket>/bronze/youtube/
```

<p align="justify">Each upload starts one full run: Glue, quality gate, Glue, dbt. Nothing else has to be started by hand.</p>

### 6. Build the QuickSight dashboard

<p align="justify">Terraform makes the VPC connection, data source and dataset. The visuals are built by hand. In the <code>Category Daily Performance</code> dataset choose <strong>Create analysis</strong>, then add this calculated field and use it wherever categories are compared:</p>

```
engagement_rate = (sum({total_likes}) + sum({total_comments})) / sum({total_views})
```

<p align="justify"><code>avg_engagement_ratio</code> is a different number: the mean of the per-video ratios. Averaging it again across days gives every day the same weight, whether it had 1 video or 90. For Entertainment in India the two give 2.7% and 1.8%.</p>

### 7. Destroy

<p align="justify">Take the screenshots, then run <strong>Actions → Destroy</strong> and type <code>DESTROY</code>.</p>

## 🔄 Data Flow

### Bronze (raw landing)
<p align="justify">Untransformed CSVs land at <code>s3://&lt;bucket&gt;/bronze/youtube/&lt;REGION&gt;videos.csv</code>. No schema enforcement here beyond the S3 event trigger.</p>

### Silver (validated, cleaned, deduplicated) - `bronze_to_silver.py`
- Spark reads the Bronze CSV distributed (no `.collect()` onto the driver).
- Before row-level validation runs, the file's **header** is diffed against an explicit expected-columns list (`detect_schema_drift` in `transform_logic.py`): a genuinely new column is logged as a `SCHEMA_DRIFT` warning and passed through untouched (additive, non-breaking), while a missing *required* column fails the DQ gate immediately with a clear reason, instead of surfacing as a wall of confusing per-row `MISSING_REQUIRED_FIELD` rejects. The result is recorded in the DQ report under `schema_drift`.
- Each row is validated **partition-by-partition** via `validate_and_clean_row`: required fields present, a real video ID (the India file has 518 rows with `#NAME?` or `#VALUE!`, left by Excel before the file was published), numeric fields parseable and non-negative, `trending_date` parseable, region resolved from filename.
- Rows that fail any check are quarantined to `s3://<bucket>/quarantine/youtube/` partitioned by `quarantine_reason` - nothing is silently dropped.
- Surviving rows are deduplicated on `(video_id, trending_date, region)` - this grain matters: it's what stops a legitimately repeated video on a different day, or the same video trending in two different regions, from being treated as an accidental duplicate.
- When duplicates carry different numbers, the row with the highest `views` (then likes, comments, dislikes) is kept. The counts are running totals, so that is the latest snapshot, and every run keeps the same row.
- A **data-quality report** (`total_bronze_rows`, `validity_rate`, `duplicate_rate`, `reasons` breakdown, and the validity of each file under `files`) is written to S3 and read back by Step Functions to decide whether to continue.
- **Silver is written only when the report passes.** A blocked file leaves Silver as it was, so none of its rows can reach Gold on a later run.
- Category names are enriched via a live YouTube Data API v3 call, with the last-known-good reference JSON in S3 as a fallback if the API call fails.
- Output is the Iceberg table `silver_videos`, partitioned by `region`/`trending_date`. A run replaces only the partitions in its file, **in one atomic commit**: a reader sees the old rows or the new rows, never half of them.

### Gold (analytics-ready) - `silver_to_gold.py`
- Every run re-reads the **entire** Silver dataset (all regions, all history so far) and does a full distributed `groupBy(category_id, trending_date, region)` aggregation - `video_count`, `total_views`, `total_likes`, `total_dislikes`, `total_comments`, `avg_views_per_video`, `avg_engagement_ratio`.
- Category names are joined in **after** aggregation (joining before it would get silently dropped by the groupBy - it's neither a grouping key nor an aggregate).
- Unknown category IDs are labeled explicitly (`Unknown (24)`) rather than dropped.
- Written to the Iceberg table `gold_category_daily_summary` and loaded into Redshift via JDBC through a stage table. The swap into the live table is a `DELETE` + `INSERT` in one transaction, so a failure leaves the previous data in place. This is a **full refresh** by default, which keeps re-runs from double-counting.
- **Incremental mode (opt-in, off by default):** setting the Terraform variable `gold_incremental_mode = true` switches this job to watermark-based processing instead - it reads only Silver rows newer than **that region's** watermark in `s3://<bucket>/control/gold_watermark.json`, replaces just those region/date partitions in the Iceberg table, and `MERGE`s into Redshift. The watermark advances only after a successful write, so a retry repeats the same work without adding rows. **Limit:** a corrected file for dates already loaded is not picked up in this mode; run a full refresh for that.
- **Video history (SCD Type 2):** `gold_dim_video` keeps one row per version of a video's title, channel and category, with `effective_from`, `effective_to` and `is_current`. The versions are worked out from Silver and applied with one Iceberg `MERGE`, which closes the old version, adds the new one and removes a version that a corrected file has made untrue. Running it again changes nothing. In the US and India files 411 videos changed at least once, 428 changes in total.
- Iceberg snapshots older than seven days are expired at the end of each run, always keeping the last five.

### Serving
- **Redshift Serverless** (private VPC, no internet gateway) holds `gold.category_daily_summary` and the dbt mart.
- **Athena** reads the three Iceberg tables: per-video detail, title history, and the title a video had on a given day.
- **QuickSight**, VPC-connected to Redshift, serves the published dashboard.
- **dbt** is the last step of the pipeline. It builds the staging view and the mart and runs 29 tests. If a staging test fails, the mart is not rebuilt, so the last good mart stays.

## 🔧 Production Problems I Hit - And How I Fixed Them

<p align="justify">This section is the part I actually think is worth reading. Anyone can post a working pipeline; here's what actually went wrong building it and how each was diagnosed and closed, in the order I hit them.</p>

### 1. A wiped local Terraform state cascaded into ~10 separate "already exists" errors
<p align="justify"><strong>Symptom:</strong> After clearing local Terraform state to work around an earlier networking tangle, every subsequent <code>terraform apply</code> failed on a <em>different</em> resource each time: <code>EntityAlreadyExists</code> (IAM roles), <code>ResourceExistsException</code> (Secrets Manager), <code>AlreadyExistsException</code> (Glue Catalog database), <code>ConflictException</code> (Redshift namespace, then workgroup), <code>ResourceAlreadyExistsException</code> (CloudWatch log group), <code>InvalidRequestException: WorkGroup is already created</code> (Athena), <code>ResourceConflictException</code> (Lambda function, then separately its S3-invoke permission) - plus, unrelated but from the same repeated-failed-build cycle, <code>VpcLimitExceeded</code> (old half-built VPCs from earlier attempts eating the 5-per-region cap) and <code>InvalidSubnet.Conflict</code> on overlapping CIDR blocks. <strong>Cause:</strong> Deleting local Terraform state doesn't delete the real AWS resources it was tracking - it just makes Terraform forget it owns them. The next <code>plan</code> tries to create everything from scratch and collides with what's already live, one resource at a time as each successive error is fixed. <strong>Fix:</strong> Built a dedicated <code>imports.tf</code> and used Terraform <code>import</code> blocks to reattach each already-existing resource to its Terraform address - VPC, Redshift namespace and workgroup, IAM roles, Secrets Manager secrets, CloudWatch log group, Athena workgroup, Glue Catalog database, Lambda function - instead of trying to delete and recreate real infrastructure. Manually deleted the genuinely orphaned dead VPCs in the console first to clear the VPC-limit block. <strong>Takeaway:</strong> never wipe local Terraform state to "start clean" once real resources exist behind it - <code>terraform import</code> is the correct tool. This one shortcut is what turned a single networking mistake into roughly a dozen cascading, unrelated-looking errors across almost every service in the stack.</p>

### 2. Step Functions IAM role not authorized to access the Log Destination
<p align="justify"><strong>Symptom:</strong> <code>AccessDeniedException: The state machine IAM Role is not authorized to access the Log Destination</code> on <code>CreateStateMachine</code>, persisting across several <code>apply</code> attempts. <strong>Diagnosis:</strong> A hand-added <code>aws_cloudwatch_log_resource_policy</code> block was using a dynamic ARN with a trailing wildcard (<code>${aws_cloudwatch_log_group.sfn_logs.arn}:*</code>) directly inside the policy JSON - CloudWatch Log Resource Policies reject variable/wildcard configurations in that position, so the policy silently failed to register, which meant Step Functions still had no grant to write to the log group. <strong>Fix:</strong> Removed the ad-hoc resource-policy block entirely and instead scoped the project's existing <code>data "aws_iam_policy_document" "sfn_log_delivery"</code> block's <code>resources</code> list explicitly to the log group's ARN (both the bare ARN and the <code>:*</code> variant, as separate list entries rather than one wildcarded string) - using the built-in policy-document pattern the project already had, instead of a hand-rolled one.</p>

### 3. Redshift connection test timing out from a BI tool
<p align="justify"><strong>Symptom:</strong> <code>Database Error: ('connection time out', TimeoutError(110, 'Connection timed out'))</code>. <strong>Cause:</strong> Networking path into the private Redshift Serverless workgroup wasn't fully wired for the client trying to reach it. <strong>Fix:</strong> Verified and corrected the security group / subnet routing so the connection resolved in seconds instead of hanging for ~5 minutes before failing.</p>

### 4. QuickSight Terraform schema drift against the pinned provider version
<p align="justify"><strong>Symptom:</strong> <code>Error: Insufficient parameters blocks</code> / <code>Error: Unsupported block type</code> on the QuickSight data-source and data-set resources. <strong>Cause:</strong> The QuickSight resource schema differs between provider versions, and my HCL didn't match the block names/nesting for the <code>hashicorp/aws</code> version actually pinned in <code>.terraform.lock.hcl</code> (<code>permissions(data_set)</code> vs <code>permission(data_source)</code>, <code>parameters</code> vs <code>data_source_parameters</code>). <strong>Fix:</strong> Checked the exact provider docs for the pinned version (6.62.0) rather than the latest docs online, and corrected the block structure to match.</p>

### 5. QuickSight data source stuck in `CREATION_FAILED` - `GENERIC_SQL_FAILURE`
<p align="justify"><strong>Symptom:</strong> <code>unexpected state 'CREATION_FAILED' ... GENERIC_SQL_FAILURE: The connection attempt failed.</code> <strong>Cause:</strong> The Redshift Serverless workgroup had <code>publicly_accessible = true</code>. Counter-intuitively, that breaks in-VPC clients like a QuickSight VPC-connection ENI, because the private-DNS resolution path AWS sets up for VPC-internal clients isn't configured the same way when the workgroup is also publicly routable. <strong>Fix:</strong> Flipped the workgroup to <code>publicly_accessible = false</code> (AWS's own recommended pattern for QuickSight-via-VPC-connection). Confirmed by the data source moving to <code>Creation complete</code> on the next apply.</p>

### 6. QuickSight `CreateDataSet` - physical table map key regex
<p align="justify"><strong>Symptom:</strong> <code>ValidationException: ... Map keys must satisfy constraint: ... pattern: [0-9a-zA-Z-]*</code> <strong>Cause:</strong> My <code>physical_table_map</code> key used an underscore, which QuickSight's key regex doesn't allow (only alphanumerics and hyphens). <strong>Fix:</strong> Renamed the key to use a hyphen instead of an underscore.</p>

### 7. The big one: pipeline failed loading `INvideos.csv` - data quality gate
<p align="justify"><strong>Symptom:</strong> Step Functions execution ended in <code>PipelineFailed</code>, cause: <em>"YouTube Lakehouse batch pipeline failed or was blocked by the data quality gate."</em> US and GB had already loaded successfully; IN was the first file to actually trip the gate. <strong>Diagnosis:</strong> Pulled the DQ report the job had already written to S3 (<code>dq-reports/bronze-to-silver/&lt;run-id&gt;.json</code>) instead of guessing from the error message alone:</p>

```json
{
  "total_bronze_rows": 37352,
  "validated_clean_rows": 32458,
  "duplicate_rows": 4894,
  "pass_rate": 0.868976,
  "threshold": 0.95,
  "pass": false,
  "reasons": { "DUPLICATE_ROW": 4894 },
  "rejected_validation_rows": 0
}

```

<p align="justify"><code>rejected_validation_rows</code> was <strong>zero</strong> - every row in the file was structurally valid. The entire shortfall was 4,894 exact duplicate rows (13.1% of the file), a known characteristic of the India export in this Kaggle dataset. The original DQ formula scored duplicate rows the same as genuinely corrupt data, so a file that was 100% structurally valid still failed the gate purely because it had a naturally higher duplicate rate than US/GB. <strong>Fix:</strong> Changed <code>data_quality_report()</code> in <code>transform_logic.py</code> to compute <code>pass</code> from a <code>validity_rate</code> - <code>(clean_rows + duplicate_rows) / total_rows</code> - instead of <code>clean_rows / total_rows</code>. Duplicates are still fully quarantined out of Silver (dedup behavior didn't change); they're just no longer scored as if they were data corruption when deciding whether the file is trustworthy. <code>duplicate_rate</code> is still reported separately for visibility. All 83 existing unit tests still passed unmodified, and re-running the numbers above through the new formula gives <code>validity_rate = 1.0</code> - correctly reflecting that the file was clean. Re-uploaded the same <code>INvideos.csv</code>; it went straight through to <code>PipelineSucceeded</code>.</p>

### 8. dbt seed connection timeout on a redeploy - `publicly_accessible = false` blocking the only network path in
<p align="justify"><strong>Symptom:</strong> <code>dbt seed</code> ran for ~4 minutes then failed with <code>Database Error ('connection time out', TimeoutError(110, 'Connection timed out'))</code>, on a redeploy where the exact same command had connected fine before. <strong>Diagnosis:</strong> Misleading first signal: the <code>redshift-data execute-statement</code> checks from Step 8 had worked fine moments earlier, which looked like proof the workgroup was reachable. It wasn't a useful signal either way - the Data API goes over the AWS control plane, not a direct network path, so it doesn't care about <code>publicly_accessible</code> at all. dbt, running from outside the VPC, connects over the real network path, and <code>redshift.tf</code> has <code>publicly_accessible = false</code> permanently baked in as the QuickSight-safe setting (Problem #5). The root cause was step ordering: this redeploy had run Step 10 (QuickSight) before Steps 8-9 (data + dbt), so the workgroup had been sitting at <code>false</code> the entire time dbt was trying to reach it. <strong>Fix:</strong> Two changes, not a one-off toggle:</p>
1. Turned `publicly_accessible` into a Terraform variable (`redshift_publicly_accessible` in `variables.tf`, default `false`) instead of a hardcoded value in `redshift.tf`, so it can be overridden per-apply without hand-editing the file.
2. Added scripts/run_dbt_step.sh, which reads the caller's public IP and passes it to Terraform as the dbt_local_access_cidr variable, opens the workgroup (publicly_accessible = true), runs dbt seed && dbt run && dbt test, then closes it back to false — with the ingress CIDR also reverting to its unroutable default — one guarded, deterministic pass instead of remembering to flip a flag twice. If dbt fails partway, `set -euo pipefail` stops the script with the workgroup left open on purpose, so the live connection is still there to debug rather than lost.

### 9. Glue crawler failed on `glue:BatchGetPartition` after a schema update succeeded
<p align="justify"><strong>Symptom:</strong> CloudWatch logs for <code>youtube-lakehouse-silver-crawler</code> showed the crawl otherwise succeeding - <code>Classification complete</code>, <code>Table youtube in database youtube_lakehouse has been updated with new schema</code>, <code>UPDATE: 1</code> - immediately followed by <code>AccessDeniedException: Service Principal: glue.amazonaws.com is not authorized to perform: glue:BatchGetPartition on resource: arn:aws:glue:&lt;region&gt;:&lt;account-id&gt;:catalog</code>. The crawler run showed <code>1 table change, 0 partition changes</code> instead of registering any of the actual partitions present in S3. <strong>Diagnosis:</strong> The IAM policy on <code>youtube-lakehouse-glue-job-role</code> (<code>iam.tf</code>, <code>GlueCatalog</code> statement) already granted <code>glue:GetPartition</code>, <code>glue:GetPartitions</code>, and <code>glue:BatchCreatePartition</code>, but not the distinct <code>glue:BatchGetPartition</code> action the crawler uses internally to read back existing partition metadata before writing new partitions. A narrow least-privilege gap, not a data or Bronze->Silver logic problem - the table schema itself updated correctly, only the partition-registration step was blocked. <strong>Fix:</strong> Added <code>"glue:BatchGetPartition"</code> to the existing <code>actions</code> list in the <code>GlueCatalog</code> statement in <code>iam.tf</code> (one line, same statement, no new resource block), then <code>terraform plan</code> (confirmed only that one in-place policy change) and <code>terraform apply</code>. Re-ran the crawler - it completed <code>Succeeded</code> and registered all 410 existing partitions in a single run (<code>0 table changes, 410 partition changes</code>), since the underlying S3 files were partitioned correctly the whole time and only needed the Catalog to be able to see them.</p>

### 10. Incremental Gold - Glue job arguments landed on the wrong resource
<p align="justify"><strong>Symptom:</strong> After wiring up <code>--WATERMARK_PATH</code> and <code>--INCREMENTAL_MODE</code>, the <code>youtube-lakehouse-silver-to-gold</code> Glue job started failing every Step Functions run with <code>Error Category: INVALID_ARGUMENT_ERROR; ... GlueArgumentError: the following arguments are required: --WATERMARK_PATH, --INCREMENTAL_MODE</code> - even though those exact keys already existed somewhere in <code>glue.tf</code>. <strong>Diagnosis:</strong> <code>aws_glue_job</code> resources each have their own independent <code>default_arguments</code> block, and the two new lines had been added to <code>bronze_to_silver</code>'s block instead of <code>silver_to_gold</code>'s - two separate Terraform resources that happen to sit near each other in the file. <code>bronze_to_silver</code> picked up two arguments it never asked for (harmless, since <code>getResolvedOptions</code> only reads what it's told to look for); <code>silver_to_gold</code> - the job whose script actually declares <code>--WATERMARK_PATH</code>/<code>--INCREMENTAL_MODE</code> as required via <code>getResolvedOptions</code> - had no defaults for them at all, so every run failed before a single line of the script executed. <strong>Fix:</strong> Moved both lines out of <code>bronze_to_silver</code>'s <code>default_arguments</code> and into <code>silver_to_gold</code>'s, keeping the same <code>s3://&lt;bucket&gt;/control/gold_watermark.json</code> path and the same <code>tostring(var.gold_incremental_mode)</code> reference. Confirmed via <code>terraform plan</code> that only the <code>silver_to_gold</code> Glue job resource's arguments changed before applying. A temporary workaround - passing the same two arguments per-execution from <code>state_functions/state_machine.json</code>'s <code>SilverToGold</code> <code>Arguments</code> block - was tried first and then reverted once the real fix landed, so the toggle has one source of truth (the Glue job default, same pattern <code>bronze_to_silver</code> already used for its own arguments) instead of two places that could drift apart. <strong>Takeaway:</strong> <code>default_arguments</code> on an <code>aws_glue_job</code> resource only apply to that specific job. A correctly-formatted argument block on the <em>wrong</em> resource produces no Terraform error at all - it fails silently until the dependent job actually runs, which makes it look like a script bug rather than a copy-paste-into-the-wrong-block mistake.</p>

### 11. Redeploy blocked by stale Secrets Manager names and an un-subscribed QuickSight account
<p align="justify"><strong>Symptom:</strong> On a redeploy, <code>terraform apply</code> failed with two unrelated errors in the same run: <code>InvalidRequestException: You can't create this secret because a secret with this name is already scheduled for deletion</code> on <strong>both</strong> Secrets Manager secrets, and <code>ResourceNotFoundException: Directory information for account &lt;id&gt; is not found</code> on the QuickSight VPC connection. <strong>Diagnosis:</strong> A prior <code>terraform destroy</code> had scheduled both secrets for deletion under AWS's default 30-day recovery window - the names stay reserved and can't be recreated until that window elapses or the secret is explicitly force-deleted. Separately, QuickSight requires a one-time manual account subscription through the console that Terraform can't provision - it hadn't survived the earlier teardown/rebuild cycle, so the VPC connection had no QuickSight account/directory to attach to. <strong>Fix:</strong> Force-deleted both secrets to free the names immediately instead of waiting out the recovery window:</p>

```bash
aws secretsmanager delete-secret --secret-id youtube-lakehouse-youtube-data-api-key --force-delete-without-recovery
aws secretsmanager delete-secret --secret-id youtube-lakehouse-redshift-credentials --force-delete-without-recovery

```

<p align="justify">Then re-subscribed to QuickSight manually through the console (Enterprise edition) for the account/region before re-running <code>terraform apply</code>. <strong>Takeaway:</strong> <code>terraform destroy</code> doesn't fully reclaim Secrets Manager names or QuickSight's account-level subscription - both need explicit manual cleanup before a clean redeploy on the same account.</p>

### 12. Adding the Iceberg Gold write broke on a Glue Data Catalog API timeout - a missing VPC endpoint, not a code bug
<p align="justify"><strong>Symptom:</strong> After adding the Iceberg <code>CREATE TABLE ... USING iceberg</code> write to <code>silver_to_gold.py</code>, the job got through the Parquet Gold write and the Redshift connection setup, then failed with <code>Unable to execute HTTP request: Connect to glue.&lt;region&gt;.amazonaws.com:443 ... Connect timed out (SDK Attempt Count: 3)</code> at the exact line calling <code>spark.sql("CREATE TABLE IF NOT EXISTS glue_catalog...")</code>. <strong>Diagnosis:</strong> <code>silver_to_gold</code> already runs with a <code>connections</code> block (for the Redshift JDBC connection), which routes the <em>entire</em> job's network traffic through the private VPC's ENIs instead of AWS's own backend. Every other Glue Catalog interaction this project had (the Silver crawler, <code>--enable-glue-datacatalog</code> on the Parquet path) is handled internally by the Glue service itself - the Iceberg write was the first time this job's own code called the Glue Data Catalog API (<code>GetTable</code>/<code>CreateTable</code>, via the Iceberg <code>GlueCatalog</code> client) from inside the VPC. <code>networking.tf</code> already had interface endpoints for Secrets Manager, Logs, and STS to avoid a NAT Gateway - but not for Glue itself, so that one call had no private path and no public one (no NAT), and timed out after three retries. <strong>Fix:</strong> Added one more interface VPC endpoint, following the exact same pattern as the existing three:</p>

```hcl
resource "aws_vpc_endpoint" "glue" {
  vpc_id              = aws_vpc.lakehouse.id
  service_name        = "com.amazonaws.${var.aws_region}.glue"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = [aws_subnet.lakehouse_a.id, aws_subnet.lakehouse_b.id, aws_subnet.lakehouse_c.id]
  security_group_ids  = [aws_security_group.glue_endpoints.id]
  private_dns_enabled = true
}

```

<p align="justify">With <code>private_dns_enabled = true</code>, the same <code>glue.&lt;region&gt;.amazonaws.com</code> hostname the job already calls now resolves privately inside the VPC - no code or job-argument change needed anywhere. <strong>Takeaway:</strong> attaching a Glue job to a VPC connection (for Redshift, in this case) silently changes the network path for <em>every</em> AWS API call that job's own code makes, not just the JDBC traffic the connection was added for. Any new AWS SDK call added later - Iceberg's Glue Catalog client here - needs its own private network path (interface endpoint or NAT) even if unrelated services were already working fine.</p>

### 13. Design review: five gaps that no failed run had shown me
<p align="justify">A review of the code in December 2026, after the pipeline was already working, found five gaps. The new tests in <code>tests/test_glue_jobs_spark.py</code> fail on the old code and pass on the new code. <strong>Status:</strong> tested locally on Spark, including the full US and India files; the AWS redeploy is pending.</p>

| Gap | Fix |
|---|---|
| Silver was written before the quality gate decided, so a blocked file's rows could reach Gold on the next good run | Silver is written only when the gate passes |
| One incremental watermark for all regions: after US, an India file with the same dates was skipped | One watermark per region |
| An incremental retry appended the same Gold rows to S3 again | Only the affected region/date partitions are replaced |
| Among duplicates with different numbers (631 rows in the India file) an arbitrary one was kept | The highest counts win, so every run gives the same totals |
| The daily backstop pointed at the bucket root instead of the Bronze folder | It reads `bronze/youtube/*.csv` and judges each file separately |

<p align="justify">The Redshift swap also changed from <code>TRUNCATE</code> to <code>DELETE</code> + <code>INSERT</code> in one transaction, because Redshift commits a <code>TRUNCATE</code> immediately and a failure right after it would have left the live table empty.</p>

### 14. Testing the upgrade on the real files found two more problems
<p align="justify"><strong>Hundreds of videos sharing one ID.</strong> The new SCD Type 2 table showed one Indian "video" with 91 versions. Its ID was <code>#NAME?</code>. An ID that starts with <code>-</code> or <code>=</code> had been read by Excel as a formula before the dataset was published, so 518 rows with 216 different titles had lost their ID, and deduplication was merging them. Those rows now go to quarantine as <code>INVALID_VIDEO_ID</code>; the file still passes the gate with 98.6% valid rows. <strong>Out of memory.</strong> The first Iceberg write of Gold failed with <code>OutOfMemoryError</code> on a small heap: Iceberg's default "fanout" writer keeps one Parquet file open per partition, and there are 410 region/date partitions. The tables now turn fanout off, so Spark sorts the rows and keeps one file open per task. <strong>Takeaway:</strong> small made-up test files passed in both cases. Only the full real files showed the problems.</p>

## ✅ Key Takeaways

- Demonstrates the Medallion Architecture (Bronze → Silver → Gold) on **real managed AWS services**, not local emulation.
- Step Functions owns orchestration, retries, DQ branching, and failure notification - Lambda stays intentionally thin (a single job: wake up the state machine).
- Distributed Spark throughout - validation via `mapPartitions`, aggregation via native `groupBy`; the full dataset is never collected onto a driver.
- Schema drift is detected at the file level before row validation runs, and Gold supports an opt-in incremental load path (S3 watermark + Redshift `MERGE`) alongside the full-refresh default.
- An explicit, tested, and **actually-triggered** data-quality gate with S3-quarantine, not just a checkbox that's always green.
- Redshift Serverless runs fully private (no public endpoint) with a VPC-connected QuickSight dashboard on top.
- Silver, Gold and the video history are Apache Iceberg tables: atomic commits, snapshots, time travel in Athena, and an SCD Type 2 `MERGE`.
- The VPC has no internet gateway and no NAT gateway. Four interface endpoints and an S3 gateway endpoint carry every AWS call.
- dbt runs inside the VPC as part of the pipeline, from one offline bundle, and enforces grain uniqueness and business rules.
- Complete CI/CD: tests, plan, manual approval, apply, live end-to-end check and one-click destroy, with no stored AWS key.
- The Redshift password is generated by Terraform. No credential is ever typed into a file.
- Cost has limits, not only alerts: a daily Redshift limit that stops queries, one retry layer instead of two, a pipeline time limit, and a monthly budget e-mail.

## ⚖️ Trade-offs & Design Decisions

<p align="justify"><strong>Region resolved from filename, not content.</strong> Simple and explicit, at the cost of requiring the uploader to keep Kaggle's original naming convention. The alternative (sniffing region from file content) would be more forgiving but far more fragile and harder to reason about.</p>

**Full-refresh Gold by default, incremental built as opt-in.** Every Silver→Gold run reprocesses the entire historical Silver dataset by default - at this data volume the cost is trivial, and it eliminates a whole category of incremental-pipeline bugs (partial state, double-counting, drift between runs). That's no longer the only mode, though: setting `gold_incremental_mode = true` in Terraform switches the job to a watermark-based path - a `control/gold_watermark.json` file in S3 tracks the last processed `trending_date` of each region, the Silver read is filtered to rows newer than that, and the Redshift load switches from a full swap to a `MERGE` keyed on `(category_id, trending_date, region)`. Full-refresh stays the default because it's simpler and safer at this scale - but the incremental path is real and tested, gated behind one Terraform variable, not just a stated intention.

<p align="justify"><strong>Table format: Iceberg for all lake tables.</strong> The first version kept Silver as plain Parquet with a crawler and Gold as Parquet plus a separate Iceberg copy. Iceberg everywhere removes the crawler and the double write, makes each load atomic, and gives the <code>MERGE</code> that SCD Type 2 needs. Delta Lake and Hudi solve the same problem; Glue, Athena and the Glue catalog support Iceberg natively, so a second format would add work without adding a capability.</p>

<p align="justify"><strong>Duplicate rows quarantined, not scored as corruption.</strong> Chose to treat "the source file has redundant rows" and "the source file has malformed rows" as two different signals (see Production Problem #7) rather than lowering the DQ threshold to make the symptom go away. A lower threshold would have hidden genuinely bad data too; a formula that distinguishes the two doesn't.</p>

<p align="justify"><strong>Redshift Serverless over provisioned Redshift.</strong> No cluster to size or pause/resume manually, and it scales to (near) zero cost between demo runs - the right trade for a portfolio project that isn't run continuously. A production workload with predictable, heavy concurrent load might do better on provisioned RA3 nodes with reserved pricing.</p>

<p align="justify"><strong>QuickSight over a code-first dashboard.</strong> Chose QuickSight specifically to demonstrate AWS-native BI and VPC-connected access to a private warehouse, versus a Streamlit/Altair dashboard (which is what the earlier local version used). Trade-off: QuickSight analyses aren't cleanly Terraform-managed, so the visual build step is manual and undocumented-as-code - noted explicitly rather than glossed over.</p>

<p align="justify"><strong>Terraform for everything except the QuickSight analysis/dashboard itself.</strong> Data sources, datasets, and the VPC connection are all Terraform-managed; the analysis/visual layer is a one-time manual build, because Terraform's QuickSight analysis support is thin and account-specific (template ARNs, etc.) in a way that doesn't reproduce cleanly across accounts.</p>

<p align="justify"><strong>dbt in CodeBuild inside the VPC.</strong> Earlier, a script opened Redshift to one public IP, ran dbt from a laptop and closed it again. Now CodeBuild runs dbt next to Redshift, so the warehouse never has a public address and nobody has to run anything. The VPC has no internet, so Python, dbt and its packages travel in one zip. The cost is a bundle of about 160 MB to build on each deployment.</p>

<p align="justify"><strong>SCD Type 2 only where it earns its place.</strong> Titles, channels and categories of a video do change, and "which title was shown when it earned those views" is a real question. Category names are simply overwritten (Type 1), because nobody needs the old spelling.</p>

<p align="justify"><strong>Deployment is started by hand.</strong> A push runs the tests but does not deploy, because the running stack costs money by the hour. The workflow plans with a read-only role; only an approved job can use the role that changes AWS.</p>

## 📚 References, Licences and AI Use

<p align="justify"><strong>Where the design comes from.</strong> The design follows published patterns rather than inventing new ones: the Medallion (Bronze/Silver/Gold) layering and the lakehouse idea, S3 event notifications to start the pipeline, Step Functions retries and error handling with the Glue <code>.sync</code> integration, a staging table plus <code>MERGE</code> for safe Redshift loads, Kimball's Type 2 slowly changing dimension for the video history, Apache Iceberg on Glue as the table format, dbt data tests, and VPC endpoints instead of a NAT Gateway.</p>

- [Databricks: What is Medallion Architecture?](https://www.databricks.com/glossary/medallion-architecture) · [Armbrust et al., Lakehouse (CIDR 2021)](https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf)
- [Amazon S3 event notifications](https://docs.aws.amazon.com/AmazonS3/latest/userguide/EventNotifications.html) · [AWS Step Functions error handling](https://docs.aws.amazon.com/step-functions/latest/dg/concepts-error-handling.html) · [Start a Glue job with Step Functions](https://docs.aws.amazon.com/step-functions/latest/dg/connect-glue.html)
- [AWS Glue job parameters](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-glue-arguments.html) · [Iceberg in AWS Glue](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-format-iceberg.html) · [Athena and Iceberg](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg.html)
- [Redshift MERGE](https://docs.aws.amazon.com/redshift/latest/dg/r_MERGE.html) · [Merge by replacing existing rows (staging table)](https://docs.aws.amazon.com/redshift/latest/dg/merge-replacing-existing-rows.html) · [Kimball: Type 2 SCD](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/type-2/)
- [QuickSight VPC connections (Enterprise)](https://docs.aws.amazon.com/quicksight/latest/user/working-with-aws-vpc.html) · [Interface VPC endpoints](https://docs.aws.amazon.com/vpc/latest/privatelink/create-interface-endpoint.html) · [S3 gateway endpoints](https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html)
- [Run dbt's build host in a VPC (CodeBuild)](https://docs.aws.amazon.com/codebuild/latest/userguide/vpc-support.html) · [OpenID Connect from GitHub to AWS](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws) · [Terraform S3 backend](https://developer.hashicorp.com/terraform/language/backend/s3)
- [dbt data tests](https://docs.getdbt.com/docs/build/data-tests) · [dbt-utils](https://github.com/dbt-labs/dbt-utils) · [IAM security best practices](https://docs.aws.amazon.com/IAM/latest/UserGuide/best-practices.html)

<p align="justify">The full list (44 references, each link checked on 15 October 2026), with the section each one supports, is in the project's implementation guide.</p>

**Data and assets.**
- Dataset: [Kaggle "Trending YouTube Video Statistics" (datasnaek)](https://www.kaggle.com/datasets/datasnaek/youtube-new), licence [CC0 1.0 (public domain)](https://creativecommons.org/publicdomain/zero/1.0/). No company, client or personal data is used.
- Category names: [YouTube Data API v3](https://developers.google.com/youtube/v3/docs/videoCategories/list), used under the [YouTube API Services Terms of Service](https://developers.google.com/youtube/terms/api-services-terms-of-service) with my own key (never in the code).
- Service icons in the architecture diagram: [AWS Architecture Icons](https://aws.amazon.com/architecture/icons/), which AWS allows customers to use in architecture diagrams.
- Screenshots: taken by me from my own AWS account, with account IDs, e-mail addresses and ARNs covered.

<p align="justify"><strong>AI use.</strong> AI assistants helped with this project: ChatGPT for local setup help and the architecture diagram, Microsoft Copilot for a deployment walkthrough, Claude for code, the deployment guide, reviews and draft documentation, and Google Gemini for troubleshooting. I deployed and ran every part in my own AWS account, hit and fixed the failures listed above, drew the flowchart myself, and checked the AI output against the code, the AWS documentation and the real error messages.</p>

## License and usage

© 2026 Arjun M. All rights reserved.

This repository is published so recruiters, hiring managers and engineers can read and evaluate my work. You may view the code, and clone and run it privately to evaluate it. You may not copy, modify, redistribute or reuse it, in whole or in part, in any other project, product, service or training dataset without my written permission. See [LICENSE](LICENSE). Third-party datasets, libraries and icons keep their own licenses.

Permission requests: arjunmpec101@gmail.com

   Commits made before 20 October 2026 were published under the MIT License; that grant applies only to copies obtained at that time.

## 🔒 Sensitive Info & How I Push This Safely

<p align="justify">This project touches real AWS account IDs, a Redshift admin password, a YouTube API key, and Terraform state that contains resource ARNs. None of that belongs in git history. Here's exactly how it's kept out.</p>

### What's already gitignored (never staged)

```
.venv/  venv/  __pycache__/  .pytest_cache/  *.pyc  *.pyo
.terraform/
terraform.tfstate
terraform.tfstate.*
terraform.tfvars
*.tfvars.json
*.auto.tfvars
.env
terraform/*.zip
dbt_project/target/
dbt_project/dbt_packages/
dbt_project/logs/
sample_data/*.csv
sample_data/*.json

```

<p align="justify"><code>terraform.tfstate</code> in particular can contain secret values in plaintext depending on the resource - it must <strong>never</strong> be committed. Only <code>terraform.tfvars.example</code> (placeholders only, no real values) is tracked.</p>

### Before every `git push`, run this checklist

```bash
git status

```

<p align="justify">Confirm <strong>none</strong> of these show up as staged or untracked-but-about-to-be-added: <code>.venv/</code>, <code>.terraform/</code>, <code>terraform.tfstate*</code>, <code>terraform.tfvars</code>, <code>dbt_project/target/</code>, <code>dbt_project/dbt_packages/</code>, any <code>*.zip</code> under <code>terraform/</code>.</p>

```bash
git diff --cached | grep -iE "AKIA[0-9A-Z]{16}|aws_secret_access_key|secret_string|password\s*=\s*['\"]"

```

<p align="justify">This should return nothing. If it returns something, <strong>unstage it and fix the source</strong> before committing - don't commit-then-fix, since the secret is then in history even if you remove it in a later commit.</p>

### Where secrets actually live instead
- **Redshift admin password** - generated by Terraform and kept in Secrets Manager and in the private, encrypted state bucket. Nobody types it.
- **YouTube API key** - stored in AWS Secrets Manager (`youtube-lakehouse-youtube-data-api-key`), read at runtime by the Glue job via `boto3`. Never appears in code, Terraform, or CI.
- **AWS access for GitHub** - no key is stored. GitHub signs in with a short-lived OIDC token that is accepted only from this repository. The deploy role also needs the approved `aws` environment. The account ID and e-mail are GitHub secrets, so logs hide them, and the plan file stays in the private state bucket.

### If a secret ever does slip into a commit
<p align="justify">Don't just delete it in a new commit - the old commit still has it in history. Rotate the credential immediately (new API key / new Redshift password), then use <code>git filter-repo</code> or BFG Repo-Cleaner to purge it from history before the next push, and force-push only after confirming no one else has pulled the bad history.</p>

### Account IDs / ARNs in this README and docs
<p align="justify">The AWS account ID and ARNs shown in this README's command examples are illustrative placeholders - replace them with your own account's values when you run these commands. They aren't secrets in the same sense as a password or API key, but there's no reason to publish a real account ID either, so they've been genericized here.</p>

## 📸 Screenshots

<p align="justify">This is the evidence a reviewer actually looks for - a README full of claims is worth far less than proof each piece really ran. Capture these <strong>before</strong> teardown, save into <code>screenshots/</code> with the names below, then they render inline in this file.</p>

<p align="justify"><strong>Pipeline evidence (do these first - they prove the orchestration actually works):</strong></p>

```
screenshots/
├── AWS_Architecture_Diagram-Dark.png              # Complete AWS architecture diagram - dark mode (AI-assisted, checked against Terraform)
├── AWS_Architecture_Diagram-Default.png           # Complete AWS architecture diagram - light mode (AI-assisted, checked against Terraform)
├── AWS_Architecture_Diagram-Dark (old).png        # Complete AWS architecture diagram - dark mode (old)
├── AWS_Architecture_Diagram-Default (old).png     # Complete AWS architecture diagram - light mode (old)
├── AWS_Event-Driven_Batch_Pipeline_Flowchart.png  # Batch pipeline flowchart, steps 1 to 10 (drawn in draw.io)
├── stepfunctions-graph-succeeded.png              # graph view of a full green run - the single most important shot
├── stepfunctions-execution-history.png            # shows the DataQualityGate branch decision
├── stepfunctions-pipeline-failed-dq-gate.png      # optional - the IN failure, kept as proof of Production Problem #7
├── dq-report-us-clean-pass.png                    # DQ_REPORT JSON from CloudWatch - clean US run
├── dq-report-in-duplicate-handling.png            # DQ_REPORT JSON from CloudWatch - India's 13.1% duplicate rate, still passes on validity_rate
├── s3-bronze-silver-gold-quarantine.png           # bucket showing all four prefixes populated
├── glue-job-run-success.png                       # a Bronze->Silver or Silver->Gold successful run's metrics
├── glue-crawler-and-catalog-table.png             # crawler result + resulting Silver table schema
├── glue-job-silver-to-gold-incremental-merge.png  # CloudWatch logs from a gold_incremental_mode=true run - watermark filter + MERGE
├── s3-control-watermark-file.png                  # control/gold_watermark.json in S3 after an incremental run
├── redshift-query-editor-gold-counts.png          # Query Editor v2, SELECT on gold.category_daily_summary
├── athena-video-detail-query-result.png           # the saved video-detail query, results shown
├── s3-gold-iceberg-prefix.png                     # gold-iceberg/category_daily_summary/ showing real data/ + metadata/ folders
├── glue-job-log-iceberg-write.png                 # CloudWatch: "Iceberg table ... updated" line from the new write block
├── athena-iceberg-table-query.png                 # SELECT * FROM category_daily_summary_iceberg, results shown
├── athena-iceberg-time-travel.png                 # DESCRIBE HISTORY / $history metadata-table query, proving real snapshots
├── secrets-manager-secret-names.png               # secret names only, never values
├── eventbridge-scheduled-rule.png                 # the daily backstop rule
├── sns-subscription-confirmed.png                 # confirmed email subscription
├── github-actions-ci-green.png                    # a passing CI run
├── dbt-tests-passing.png                          # optional - all 27 dbt tests passing
├── dbt-docs-lineage.png                           # dbt docs lineage graph: source -> staging -> mart
├── iam-roles-list.png                             # IAM roles filtered on youtube-lakehouse (account ID redacted)
├── iam-glue-role-batchgetpartition.png            # glue-job-role policy showing glue:BatchGetPartition (Production Problem #9)
├── lambda-s3-trigger.png                          # trigger_pipeline function with its S3 trigger on bronze/
├── stepfunctions-definition-retry-dq-gate.png     # state machine definition: Retry block + DataQualityGate Choice state
├── glue-job-silver-to-gold-details.png            # optional - Glue version, G.1X, 2 workers, VPC connection
├── redshift-table-sizes.png                       # svv_table_info result: rows and MB for the gold and marts tables
├── redshift-workgroup-private-config.png          # workgroup youtube-lakehouse-wg: 8/16 RPU, Publicly accessible = Off
├── vpc-endpoints.png                              # S3 gateway + 4 interface endpoints, no NAT gateway
├── dashboard-bar-views-by-category.png
├── dashboard-line-trend-by-region.png
└── dashboard-pivot-region-category.png

```

### Pipeline orchestration

![Step Functions successful run](screenshots/stepfunctions-graph-succeeded.png)

<p align="justify"><em>The DQ gate branch, and the actual failure it caught on the India file (Production Problem #7 above):</em></p>

![Step Functions execution history](screenshots/stepfunctions-execution-history.png)
![Step Functions DQ gate failure](screenshots/stepfunctions-pipeline-failed-dq-gate.png)

<p align="justify"><em>The <code>DQ_REPORT</code> itself, straight from CloudWatch logs - a clean US run next to the India run that actually tripped the gate on its 13.1% duplicate rate, and still correctly passes on <code>validity_rate</code> after the Problem #7 fix:</em></p>

![DQ report - clean pass](screenshots/dq-report-us-clean-pass.png)
![DQ report - duplicate handling](screenshots/dq-report-in-duplicate-handling.png)

### Incremental Gold proof

<p align="justify"><em>Proof that <code>gold_incremental_mode</code> actually ran the watermark/<code>MERGE</code> path, not just that the code exists - the Glue job log showing the watermark filter and advance, next to the S3 control file it wrote:</em></p>

![Incremental Gold - watermark filter and advance applied](screenshots/glue-job-silver-to-gold-incremental-merge.png)
![S3 control - gold watermark file](screenshots/s3-control-watermark-file.png)

### Iceberg Gold proof

<p align="justify"><em>Proof the additive Iceberg copy is a real Iceberg table, not just flat Parquet with a new name - the S3 layout showing genuine <code>data/</code> and <code>metadata/</code> folders, the Glue job log confirming the write, and an Athena query returning a snapshot history rather than just rows:</em></p>

![S3 - gold-iceberg prefix with data/metadata folders](screenshots/s3-gold-iceberg-prefix.png)
![Glue job log - Iceberg write confirmed](screenshots/glue-job-log-iceberg-write.png)
![Athena - Iceberg table query result](screenshots/athena-iceberg-table-query.png)
![Athena - Iceberg time travel / snapshot history](screenshots/athena-iceberg-time-travel.png)

### Security, networking and access proof

<p align="justify"><em>Least-privilege IAM, the network layout that replaces a NAT Gateway, and the private Redshift workgroup. The <code>glue:BatchGetPartition</code> statement is the exact permission missing in Production Problem #9. Account IDs are redacted in every screenshot.</em></p>

![IAM - the five project roles](screenshots/iam-roles-list.png)
![IAM - glue-job-role policy with glue:BatchGetPartition](screenshots/iam-glue-role-batchgetpartition.png)
![VPC endpoints - S3 gateway plus four interface endpoints](screenshots/vpc-endpoints.png)
![Redshift Serverless workgroup - private, 8 to 16 RPU](screenshots/redshift-workgroup-private-config.png)

### Orchestration configuration proof

<p align="justify"><em>What actually starts and controls a run: the Lambda's S3 trigger, the Step Functions definition with its retry policy and the data quality gate decision, and the Glue job settings for the VPC-connected Silver to Gold job.</em></p>

![Lambda - S3 trigger on bronze/](screenshots/lambda-s3-trigger.png)
![Step Functions - Retry block and DataQualityGate](screenshots/stepfunctions-definition-retry-dq-gate.png)
![Glue - silver_to_gold job details](screenshots/glue-job-silver-to-gold-details.png)

### Warehouse and dbt proof

<p align="justify"><em>Row counts and sizes for the live and mart tables in Redshift, all 27 dbt tests passing against the live warehouse, and the auto-generated dbt documentation lineage graph.</em></p>

![Redshift - table row counts and sizes](screenshots/redshift-table-sizes.png)
![dbt - 27 of 27 tests passing](screenshots/dbt-tests-passing.png)
![dbt docs - lineage graph](screenshots/dbt-docs-lineage.png)

### Dashboard

| Views by category | Trend over time by region |
|---|---|
| ![Views by category](screenshots/dashboard-bar-views-by-category.png) | ![Trend by region](screenshots/dashboard-line-trend-by-region.png) |

<p align="justify"><strong>Regional breakdown (category × region, with <code>avg_engagement_ratio</code> correctly set to Average aggregation):</strong></p>

![Regional breakdown](screenshots/dashboard-pivot-region-category.png)

## 🧪 Local Tests

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pytest tests/ -v

```

<p align="justify">99 tests, no AWS account needed. They cover the validation rules, the quality report, deduplication, watermarks, the API client and the trigger. Twelve of them run the two real Glue scripts on Spark 3.5.6 with real Iceberg tables, including the SCD Type 2 <code>MERGE</code>, a failed load, a retry and a corrected file; only S3 (a folder) and Redshift (DuckDB) are replaced. Install <code>requirements-spark.txt</code> to include them.</p>

## 🧹 Teardown & Cost Control

<p align="justify">QuickSight access disappears with the stack, so capture the screenshots first. Then run <strong>Actions → Destroy</strong> and type <code>DESTROY</code>. It empties the bucket, deletes everything Terraform made, and fails if a bucket, Redshift workgroup or VPC endpoint is left. The bootstrap stack stays for the next deployment. The QuickSight subscription is separate: cancel it in the QuickSight console if you are done with it.</p>

## 🗣️ Interview Story

- **Bronze:** preserve source data as-is; region is derived from filename, not inferred from content.
- **Silver:** validate, normalize, deduplicate, quarantine bad rows with reasons, commit to Iceberg only if the quality gate passes.
- **Gold:** distributed category/day/region aggregation into Iceberg and a private warehouse, full refresh by default with an incremental option, plus an SCD Type 2 history of every video.
- **Orchestration:** Step Functions owns retries, DQ branching, the dbt step and failure alerting - Lambda is intentionally thin.
- **Data quality:** a real gate that has actually triggered on real data (see Production Problem #7) and was refined based on what tripped it - not a pipeline that's simply never seen messy input.
- **Warehouse:** Redshift Serverless, fully private, VPC-connected BI.
- **Ad hoc:** Athena reads Silver and the history tables without forcing everything through Redshift.
- **Testing:** Python unit tests cover functional logic; dbt covers warehouse constraints and business rules; CI runs both plus Terraform validation on every push.
- **Security:** Secrets Manager, private Redshift, encrypted S3, blocked public access, TLS-only S3, least-privilege runtime roles, and nothing sensitive ever committed to git.
