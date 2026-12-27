{# A generic test: every value of a column is inside a range. #}
{% test between(model, column_name, min, max) %}
    select * from {{ model }} where {{ column_name }} < {{ min }} or {{ column_name }} > {{ max }}
{% endtest %}
