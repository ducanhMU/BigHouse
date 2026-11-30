{# prod: dùng đúng schema khai trong model (silver/gold). dev: mọi thứ vào schema dev_<tên> của target. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if target.name == 'prod' and custom_schema_name is not none -%}
    {{ custom_schema_name | trim }}
  {%- else -%}
    {{ target.schema }}
  {%- endif -%}
{%- endmacro %}
