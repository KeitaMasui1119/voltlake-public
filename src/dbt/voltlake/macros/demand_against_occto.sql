{#-
  The body of a stg_*_check model: each whole day of a source's demand
  against the demand of all ten areas at OCCTO (from 2024-04-01 on).

  `hours` is the name of a CTE with area_name, target_date, hour_of_day and
  demand_mwh, one row per hour. A gap is the sum of the hourly differences over
  the other side's demand, so it sees the shape of the day and not only its
  total: by the total alone, a day of Chubu's demand passes for Kansai's on two
  days out of three (docs/design/gold-dbt.md).

  Another area has to fit at least twice as well before the day counts as that
  area's. The files' first figures are up to 3% off, and then an area of the same
  size can come nearly as close. The comparison is not written as a quotient: an
  exact copy of another area's day would make it null, and a null passes a test.
-#}
{% macro demand_against_occto(hours) %}
gaps as (
    select
        reported.area_name,
        reported.target_date,
        published.area as occto_area_name,
        sum(abs(reported.demand_mwh - published.demand_mwh))
        / nullif(sum(published.demand_mwh), 0) as gap_ratio
    from {{ hours }} as reported
    inner join {{ source('silver', 'occto_area_demand_actuals') }} as published
        on
            reported.target_date = published.target_date
            and reported.hour_of_day = published.hour_of_day
    group by reported.area_name, reported.target_date, published.area
    having count(reported.demand_mwh + published.demand_mwh) = 24
),

compared as (
    select
        area_name,
        target_date,
        max(gap_ratio) filter (
            where occto_area_name = area_name
        ) as demand_gap_ratio,
        min(gap_ratio) filter (
            where occto_area_name != area_name
        ) as closest_other_gap_ratio,
        arg_min(occto_area_name, gap_ratio) filter (
            where occto_area_name != area_name
        ) as closest_other_area_name
    from gaps
    group by area_name, target_date
)

select
    *,
    coalesce(
        demand_gap_ratio > 2 * closest_other_gap_ratio, false
    ) as fits_another_area
from compared
where demand_gap_ratio is not null
{% endmacro %}
