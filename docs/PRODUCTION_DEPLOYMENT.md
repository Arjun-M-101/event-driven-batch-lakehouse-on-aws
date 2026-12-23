# Deployment guide

GitHub Actions deploys, checks and destroys the stack. You set it up once.

## 1. One-time setup in AWS

1. Open CloudFormation in **ap-south-1** → **Create stack** → **Upload a template file** → `bootstrap/github-oidc.yaml`.
2. Stack name: `lakehouse-bootstrap`. Enter `BudgetEmail`. If this account already has a GitHub identity provider (IAM → Identity providers → `token.actions.githubusercontent.com`), set `CreateGitHubProvider` to `false`.
3. Tick the IAM acknowledgement and create the stack. It takes about a minute.

It makes the private Terraform state bucket, two roles and a monthly budget. For a fork, change the three GitHub parameters to your repository; the ids come from `https://api.github.com/repos/<owner>/<repo>`.

| Role | Who can use it | What it can do |
|---|---|---|
| `youtube-lakehouse-ci-plan` | The `main` branch | Read the account and write the plan to the state bucket |
| `youtube-lakehouse-ci-deploy` | Only a job in the approved `aws` environment | Change AWS. For IAM: only roles named `youtube-lakehouse-*`, and never the two CI roles |

The deploy role is broad because the project uses many services. What protects it is the approval, the single repository it trusts, and tokens that last at most two hours.

## 2. One-time setup in GitHub

1. **Settings → Environments → New environment** → `aws` → tick **Required reviewers**, add yourself, save. Leave "Prevent self-review" off.
2. In the same page set **Deployment branches** to `main` only.
3. **Settings → Secrets and variables → Actions → New repository secret:**

| Secret | Needed | Value |
|---|---|---|
| `AWS_ACCOUNT_ID` | yes | 12 digits. A secret only so that logs hide it |
| `ALERT_EMAIL` | yes | Gets the failure e-mails |
| `QUICKSIGHT_USER_ARN` | for the dashboard | Changes when you subscribe to QuickSight again. `aws quicksight list-users --aws-account-id <id> --namespace default --region <QuickSight home region>` |
| `YOUTUBE_API_KEY` | no | Without it the bundled category list is used |

Delete the old secrets `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `REDSHIFT_ADMIN_PASSWORD`, and deactivate that access key in IAM.

## 3. Deploy

**Actions → Deploy → Run workflow** on `main`.

1. **Tests:** pytest with Spark and Iceberg, Terraform validate, dbt parse, template checks.
2. **Plan:** builds the dbt bundle and shows the Terraform plan. Read it.
3. **Approve:** Review deployments → `aws` → Approve and deploy.
4. **Apply:** exactly the reviewed plan. A first deployment takes about 10 to 15 minutes, mostly Redshift and VPC endpoints.
5. **Live check:** uploads three small files for countries that the demo data does not use (JP, MX, KR) and checks Silver, SCD Type 2, Redshift, the dbt mart and the quality gate. It removes its files and Silver rows afterwards.

Confirm the SNS subscription e-mail as soon as it arrives. The bad MX file sends one failure e-mail on purpose.

## 4. Load data

```bash
aws s3 cp USvideos.csv s3://<bucket>/bronze/youtube/
aws s3 cp INvideos.csv s3://<bucket>/bronze/youtube/
```

Keep the file names; the first two letters are the region. Expected flow in Step Functions:

`BronzeToSilver → ReadDataQualityReport → DataQualityGate → SilverToGold → DbtBuild → PipelineSucceeded`

Expected numbers with the Kaggle files:

| | US | IN |
|---|---|---|
| Rows in the file | 40,949 | 37,352 |
| Rejected (`INVALID_VIDEO_ID`) | 0 | 518 |
| Duplicates | 50 | 4,569 |
| Rows in Silver | 40,899 | 32,265 |
| Validity rate | 100% | 98.6% |
| Gold rows | 2,864 | 2,366 |
| Videos in the history table | 6,351 | 16,305 |
| Attribute changes found | 140 | 288 |

## 5. Look at the results

- **Athena** → workgroup `youtube-lakehouse-detail` → Saved queries: `title-history`, `title-on-that-day`, `table-snapshots`, `video-detail`, `likes-vs-comments`.
- **Redshift** → Query editor v2: `SELECT region, COUNT(*), SUM(total_views) FROM gold.category_daily_summary GROUP BY region;` The dbt mart is `marts_marts.fct_category_daily_performance`.
- **CodeBuild** → `youtube-lakehouse-dbt` → the build log ends with `PASS=32`.
- **dbt docs:** `aws s3 cp s3://<bucket>/dbt-docs/index.html dbt-docs.html`, then open the file.
- **CloudWatch** → Dashboards → `youtube-lakehouse-pipeline`.
- **QuickSight:** `python3 scripts/create_dashboard.py --user <QuickSight user name>` makes or updates the dashboard.

Time travel in Athena, with a `snapshot_id` from the `table-snapshots` query:

```sql
SELECT region, COUNT(*) FROM silver_videos FOR VERSION AS OF <snapshot_id> GROUP BY region;
```

## 6. Destroy

If you made the dashboard, delete it first: `python3 scripts/create_dashboard.py --delete`. Then **Actions → Destroy → Run workflow**, type `DESTROY`, approve. The job fails if a bucket, a Redshift workgroup or a VPC endpoint is left. The bootstrap stack stays for next time. To remove that too, delete the CloudFormation stack and then the state bucket.

## Cost limits

- Redshift: at most 16 RPU-hours a day (`redshift_daily_rpu_hours`); after that it refuses queries until the next day.
- Glue: two workers, 30 minutes at most, one retry. Step Functions: two hours at most. dbt: 15 minutes at most.
- Budget: e-mails at 50% and 80% of the monthly amount, and when the forecast passes 100%.
- The four interface endpoints and QuickSight cost money even when nothing runs, so destroy the stack when you finish.

## Deploy from your own machine instead

The state bucket from step 1 is still needed. Use Linux or WSL.

```bash
python3 -m pip install uv && bash scripts/build_dbt_bundle.sh
cd terraform
cp terraform.tfvars.example terraform.tfvars      # fill in alert_email
terraform init -backend-config="bucket=youtube-lakehouse-tfstate-<account id>"
terraform plan -out=tfplan
terraform apply tfplan
python3 ../scripts/e2e_check.py --bucket "$(terraform output -raw lakehouse_bucket_name)"   # needs boto3
terraform destroy
```
