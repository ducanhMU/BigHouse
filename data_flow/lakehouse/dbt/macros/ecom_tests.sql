{# Test dùng chung cho các model gold (sales__*, ops__*...), không cần package ngoài. #}

{% test ecom_min_value(model, column_name, min_value, strict=false) %}
select {{ column_name }} from {{ model }}
where {{ column_name }} is not null and {{ column_name }} {{ '<=' if strict else '<' }} {{ min_value }}
{% endtest %}

{% test ecom_between(model, column_name, min_value, max_value) %}
select {{ column_name }} from {{ model }}
where {{ column_name }} is not null and ({{ column_name }} < {{ min_value }} or {{ column_name }} > {{ max_value }})
{% endtest %}

{% test ecom_unique_combination(model, columns) %}
select {{ columns | join(', ') }}, count(*) as n from {{ model }}
group by {{ columns | join(', ') }} having count(*) > 1
{% endtest %}

{% test ecom_not_before(model, column_name, other) %}
select {{ column_name }} from {{ model }} where {{ column_name }} < {{ other }}
{% endtest %}
