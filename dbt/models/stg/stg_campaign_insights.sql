{{ 
  config(
    materialized = 'ephemeral',
    tags = ['stg', 'google', 'campaign']
  ) 
}}

{% set company = var('company') %}
{% set raw_schema = company ~ '_dataset_google_api_raw' %}
{% set table_prefix = company ~ '_table_google_' %}

{% if execute %}

    {% set tables_query %}
        select table_name
        from `{{ target.project }}.{{ raw_schema }}.INFORMATION_SCHEMA.TABLES`
        where table_name like '{{ table_prefix }}%_campaign_m______'
    {% endset %}

    {% set results = run_query(tables_query) %}
    {% set table_names = results.columns[0].values() if results is not none else [] %}

{% else %}
    {% set table_names = [] %}
{% endif %}

{% if table_names | length == 0 %}

select
    cast(null as string)  as department,
    cast(null as string)  as account,

    cast(null as date)    as date,
    cast(null as string)  as month,
    cast(null as int64)   as year,

    cast(null as string)  as customer_id,
    cast(null as string)  as campaign_id,
    cast(null as string)  as channel_type,

    cast(null as int64)   as impressions,
    cast(null as int64)   as clicks,
    cast(null as float64) as spend,
    cast(null as float64) as conversions,
    cast(null as float64) as conversion_value

from (select 1)
where false

{% else %}

{% for table_name in table_names %}

select
    split('{{ table_name }}', '_')[offset(3)] as department,
    split('{{ table_name }}', '_')[offset(4)] as account,
    
    DATE(date) as date,
    month,
    year,
    
    customer_id,
    campaign_id,
    cast(channel_type as string) as channel_type,

    cast(impressions as int64) as impressions,
    cast(clicks as int64) as clicks,
    cast(spend as float64) as spend,
    cast(conversions as float64) as conversions,
    cast(conversion_value as float64) as conversion_value

from `{{ target.project }}.{{ raw_schema }}.{{ table_name }}`
{% if not loop.last %} union all {% endif %}

{% endfor %}

{% endif %}