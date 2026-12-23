#!/usr/bin/env python3
"""Create or update the QuickSight dashboard on the dataset that Terraform made.

  python scripts/create_dashboard.py --user <QuickSight user name>

Terraform cannot delete a dashboard it did not make, so run this with --delete before the Destroy workflow.
"""
import argparse
import time

import boto3

DATASET = "youtube-lakehouse-category-daily-performance"
DASHBOARD = "youtube-lakehouse-dashboard"
DS = "gold"
RATE = "(sum({total_likes}) + sum({total_comments})) / sum({total_views})"


def col(name):
    return {"DataSetIdentifier": DS, "ColumnName": name}


def dim(name, field):
    return {"CategoricalDimensionField": {"FieldId": field, "Column": col(name)}}


def total(name, field):
    return {"NumericalMeasureField": {"FieldId": field, "Column": col(name),
                                      "AggregationFunction": {"SimpleNumericalAggregation": "SUM"}}}


def rate(field):
    """The weighted rate is already an aggregate, so QuickSight must not aggregate it again."""
    return {"NumericalMeasureField": {"FieldId": field, "Column": col("engagement_rate"), "FormatConfiguration": {
        "FormatConfiguration": {"PercentageDisplayFormatConfiguration": {"DecimalPlacesConfiguration": {"DecimalPlaces": 1}}}}}}


def text(value):
    return {"Visibility": "VISIBLE", "FormatText": {"PlainText": value}}


def by(field, direction="DESC"):
    return [{"FieldSort": {"FieldId": field, "Direction": direction}}]


def bar(vid, title, category, values, colors, sort):
    return {"BarChartVisual": {"VisualId": vid, "Title": text(title), "ChartConfiguration": {
        "FieldWells": {"BarChartAggregatedFieldWells": {"Category": category, "Values": values, "Colors": colors}},
        "SortConfiguration": {"CategorySort": sort, "CategoryItemsLimit": {"ItemsLimit": 20, "OtherCategories": "EXCLUDE"}},
        "Orientation": "HORIZONTAL", "BarsArrangement": "CLUSTERED"}}}


def definition(dataset_arn):
    visuals = [
        bar("views", "Total views by category and country", [dim("category_name", "c1")],
            [total("total_views", "v1")], [dim("region", "r1")], by("v1")),
        bar("rate", "Engagement rate: (likes + comments) / views", [dim("category_name", "c2")],
            [rate("e2")], [dim("region", "r2")], by("e2")),
        {"LineChartVisual": {"VisualId": "trend", "Title": text("Trending videos per day"), "ChartConfiguration": {
            "FieldWells": {"LineChartAggregatedFieldWells": {
                "Category": [{"DateDimensionField": {"FieldId": "d3", "Column": col("trending_date"), "DateGranularity": "DAY"}}],
                "Values": [total("video_count", "n3")], "Colors": [dim("region", "r3")]}},
            "SortConfiguration": {"CategorySort": by("d3", "ASC"), "CategoryItemsLimitConfiguration": {
                "ItemsLimit": 400, "OtherCategories": "EXCLUDE"}},
            "Type": "LINE"}}},
        {"PivotTableVisual": {"VisualId": "table", "Title": text("Country and category"), "ChartConfiguration": {
            "FieldWells": {"PivotTableAggregatedFieldWells": {
                "Rows": [dim("region", "r4"), dim("category_name", "c4")],
                "Values": [total("video_count", "n4"), total("total_views", "v4"), rate("e4")]}}}}},
    ]
    ids = ["views", "rate", "trend", "table"]
    layout = [{"ElementId": vid, "ElementType": "VISUAL", "ColumnIndex": 18 * (n % 2), "ColumnSpan": 18,
               "RowIndex": 12 * (n // 2), "RowSpan": 12} for n, vid in enumerate(ids)]
    return {"DataSetIdentifierDeclarations": [{"Identifier": DS, "DataSetArn": dataset_arn}],
            "CalculatedFields": [{"DataSetIdentifier": DS, "Name": "engagement_rate", "Expression": RATE}],
            "Sheets": [{"SheetId": "main", "Name": "Category performance", "ContentType": "INTERACTIVE", "Visuals": visuals,
                        "Layouts": [{"Configuration": {"GridLayout": {"Elements": layout}}}]}]}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--user", help="QuickSight user that gets the dashboard")
    parser.add_argument("--region", default="ap-south-1")
    parser.add_argument("--delete", action="store_true")
    args = parser.parse_args()
    account = boto3.client("sts").get_caller_identity()["Account"]
    qs = boto3.client("quicksight", region_name=args.region)
    key = {"AwsAccountId": account, "DashboardId": DASHBOARD}
    if args.delete:
        qs.delete_dashboard(**key)
        print("Dashboard deleted")
        return
    if not args.user:
        parser.error("--user is needed")
    user = qs.describe_user(AwsAccountId=account, Namespace="default", UserName=args.user)["User"]["Arn"]
    dataset = qs.describe_data_set(AwsAccountId=account, DataSetId=DATASET)["DataSet"]["Arn"]
    body = {**key, "Name": "YouTube trending: category performance", "Definition": definition(dataset)}
    try:
        qs.create_dashboard(**body, Permissions=[{"Principal": user, "Actions": [f"quicksight:{name}" for name in (
            "DescribeDashboard", "ListDashboardVersions", "UpdateDashboardPermissions", "QueryDashboard",
            "UpdateDashboard", "DeleteDashboard", "DescribeDashboardPermissions", "UpdateDashboardPublishedVersion")]}])
        version = 1
    except qs.exceptions.ResourceExistsException:
        version = int(qs.update_dashboard(**body)["VersionArn"].rsplit("/", 1)[-1])

    while (state := qs.describe_dashboard(**key, VersionNumber=version)["Dashboard"]["Version"])["Status"].endswith("IN_PROGRESS"):
        time.sleep(3)
    print("Version", version, state["Status"], state.get("Errors", ""))
    if not state["Status"].endswith("SUCCESSFUL"):
        raise SystemExit(1)
    if version > 1:  # an update stays a draft until it is published
        qs.update_dashboard_published_version(**key, VersionNumber=version)
    print(f"https://{args.region}.quicksight.aws.amazon.com/sn/dashboards/{DASHBOARD}")


if __name__ == "__main__":
    main()
