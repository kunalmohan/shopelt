{# A generic test so the project needs no packages: the columns together must be unique. #}
{% test dbt_utils_free_unique_combination(model, columns) %}
select {{ columns | join(', ') }}, count(*) as n
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}

{% test dbt_utils_free_positive(model, column_name) %}
select * from {{ model }} where {{ column_name }} <= 0
{% endtest %}
