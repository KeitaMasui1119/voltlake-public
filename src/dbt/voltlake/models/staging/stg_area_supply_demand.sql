-- The eight companies' 30-minute supply and demand as one table. Slots without
-- a demand value (days published ahead as empty rows) are left out.
{% set areas = [
    'hokkaido', 'tohoku', 'tokyo', 'chubu', 'hokuriku', 'kansai', 'chugoku', 'shikoku'
] %}

{% for area in areas %}
    select
        '{{ area }}' as area_name,
        * exclude (source_data, status, ingestion_time, ingestion_date, execution_id)
    from {{ source('silver', 'area_supply_demand_' ~ area) }}
    where demand_mw is not null
    {% if not loop.last %}union all by name{% endif %}
{% endfor %}
