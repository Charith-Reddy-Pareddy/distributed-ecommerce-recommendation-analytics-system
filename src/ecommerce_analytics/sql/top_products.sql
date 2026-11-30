-- The ten most reviewed catalog products.
select
    p.asin,
    p.name,
    p.category,
    count(*) as reviews,
    round(avg(r.rating), 2) as mean_rating
from read_csv($reviews) r
join read_json($products) p using (asin)
group by p.asin, p.name, p.category
order by reviews desc
limit 10
