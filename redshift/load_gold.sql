-- Loads the Gold file of one run into Redshift. Step Functions sends these
-- statements as one batch, and the Redshift Data API runs a batch as one
-- transaction. If any statement fails, everything is rolled back and the live
-- table keeps yesterday's rows. The slow part (COPY) is done before the live
-- table is touched. Never use TRUNCATE here: Redshift commits it at once.
DELETE FROM gold.category_daily_summary_stage;
COPY gold.category_daily_summary_stage FROM 's3://BUCKET/redshift-tmp/gold/RUN_ID/part-' IAM_ROLE 'LOAD_ROLE' FORMAT AS PARQUET;
DELETE FROM gold.category_daily_summary;
INSERT INTO gold.category_daily_summary SELECT * FROM gold.category_daily_summary_stage;
