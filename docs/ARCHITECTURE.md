# Architecture Notes

## Why this is the right AWS version of the original project

The project keeps the same learning narrative as the open-source batch version but maps every major stage to AWS-managed services.

| Concern | AWS implementation |
|---|---|
| Raw storage | S3 Bronze |
| Validation / normalization | Glue Spark |
| Rejected rows | S3 Quarantine |
| Curated lake data | Silver, Gold and video history as Apache Iceberg tables on S3 |
| Catalog | Glue Data Catalog |
| Orchestration | Step Functions |
| Event trigger | Lambda |
| Backstop trigger | EventBridge Scheduler |
| Warehouse | Redshift Serverless |
| Ad-hoc detail | Athena |
| Semantic SQL layer | dbt on Redshift, run by CodeBuild inside the VPC |
| BI | QuickSight |
| Alerts | SNS |
| Secrets | Secrets Manager |
| Logs | CloudWatch Logs |

## Data grain

### Silver - `silver_videos` (Iceberg)

One row per `(video_id, trending_date, region)` after validation and deduplication.

### Gold - `gold_category_daily_summary` (Iceberg) and `gold.category_daily_summary` (Redshift)

One row per `(category_id, trending_date, region)`. A category can trend on the same date in several countries, so region is part of the key.

### Video history - `gold_dim_video` (Iceberg, SCD Type 2)

One row per `(region, video_id, version)`. `video_key` is the surrogate key and stays the same on every rebuild. A new version starts on the first day the title, channel or category is different. `effective_to` is the day before the next version, or null for the current one.

## Runtime boundaries

The S3-trigger Lambda only starts one Step Functions execution. Step Functions owns the order of the steps, retries, the quality gate, dbt and alerts.

One Glue job runs both parts, Bronze to Silver and Silver to Gold, so Spark starts once. It runs outside the VPC: it uses only S3 and the Glue Data Catalog, and may call the YouTube Data API. It leaves one Parquet file for Redshift, which fetches it with COPY. The dbt build runs inside the VPC, next to Redshift. The VPC has no route to the internet, so dbt runs from a bundle that already holds Python, dbt and its packages.

## Failure behavior

- Invalid row -> quarantine and quality report.
- Duplicate row -> quarantine with `DUPLICATE_ROW`.
- File below the quality threshold -> nothing is written to Silver, SNS e-mail, run marked failed.
- Glue error -> one retry by Step Functions, then SNS e-mail.
- Gold or history write fails -> the run stops before Redshift, which keeps its previous rows.
- `COPY` or the swap fails -> the whole transaction is rolled back, SNS e-mail.
- dbt test fails -> the mart is not rebuilt, SNS e-mail.
- YouTube API failure -> the category reference in S3 is used and the run continues.
- Run longer than two hours, or trigger Lambda error -> CloudWatch alarm.

## Deployment

Terraform state is in a private, versioned S3 bucket with native locking. GitHub Actions signs in with OIDC: a read-only role makes the plan, and a deploy role that only the approved `aws` environment can use applies that same plan.

## What a team would add

Separate development and production accounts, a read-only Redshift user for BI, a permissions boundary on the roles that the deploy role creates, and IAM Identity Center for people.
