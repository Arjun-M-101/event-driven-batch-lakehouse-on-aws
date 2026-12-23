-- Mart: business-ready table for dashboards. Joins the staging rollup with
-- human-readable category names and ranks categories within each
-- (day, region) by total views — this is the table QuickSight/whatever BI
-- tool points at.

with staged as (
    select * from {{ ref('stg_category_daily_summary') }}
),

categories as (
    select * from {{ ref('youtube_categories') }}
)

select
    staged.trending_date,
    staged.region,
    staged.category_id,
    categories.category_name,
    staged.video_count,
    staged.total_views,
    staged.total_likes,
    staged.total_comments,
    staged.total_dislikes,
    staged.avg_views_per_video,
    -- Two different questions. engagement_rate is the category's real rate:
    -- all likes and comments over all views. avg_engagement_ratio is the mean
    -- of the per-video ratios, so a tiny video counts as much as a viral one.
    ((staged.total_likes + staged.total_comments)::double precision
        / nullif(staged.total_views, 0))::decimal(9, 6) as engagement_rate,
    staged.avg_engagement_ratio,
    rank() over (
        partition by staged.trending_date, staged.region
        order by staged.total_views desc
    ) as views_rank_in_day

from staged
left join categories
    on staged.category_id = categories.category_id
