-- One row per day. MetricFlow needs a time spine.
select cast(range as date) as date_day
from range(date '1871-01-01', date '2101-01-01', interval 1 day)
