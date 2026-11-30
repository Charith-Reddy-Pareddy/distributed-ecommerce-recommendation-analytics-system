-- How many products fall in each review-count range.
with per_product as (
    select asin, count(*) as n
    from read_csv($reviews)
    group by asin
)
select
    case
        when n < 100 then 'under 100'
        when n < 250 then '100-249'
        when n < 500 then '250-499'
        when n < 1000 then '500-999'
        when n < 2500 then '1,000-2,499'
        when n < 5000 then '2,500-4,999'
        else '5,000+'
    end as bucket,
    min(n) as low,
    count(*) as products,
    sum(n) as reviews
from per_product
group by bucket
order by low
