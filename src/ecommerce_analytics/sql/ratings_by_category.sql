-- Star counts and mean rating per catalog category.
select
    p.category,
    count(*) as reviews,
    round(avg(r.rating), 3) as mean_rating,
    count(*) filter (where r.rating = 1) as stars_1,
    count(*) filter (where r.rating = 2) as stars_2,
    count(*) filter (where r.rating = 3) as stars_3,
    count(*) filter (where r.rating = 4) as stars_4,
    count(*) filter (where r.rating = 5) as stars_5
from read_csv($reviews) r
join read_json($products) p using (asin)
group by p.category
order by reviews desc
