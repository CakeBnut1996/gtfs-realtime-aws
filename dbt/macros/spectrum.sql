{% macro create_spectrum_schema() %}
    create external schema if not exists spectrum
    from data catalog
    database '{{ env_var("GLUE_DATABASE_NAME", "wego_gtfs_raw") }}'
    region '{{ env_var("AWS_REGION", "us-east-1") }}'
    iam_role default
{% endmacro %}

{% macro register_vehicle_position_partitions() %}
    {% set partitions = var('batch_partitions', []) %}
    {% if partitions %}
        alter table spectrum.vehicle_positions add if not exists
        {% for partition in partitions %}
            partition (
                year='{{ partition["year"] }}',
                month='{{ partition["month"] }}',
                day='{{ partition["day"] }}',
                hour='{{ partition["hour"] }}'
            )
            location 's3://{{ env_var("S3_BUCKET_NAME") }}/raw_vehicle_positions/year={{ partition["year"] }}/month={{ partition["month"] }}/day={{ partition["day"] }}/hour={{ partition["hour"] }}/'
        {% endfor %}
    {% else %}
        select 1
    {% endif %}
{% endmacro %}
