-- Review count and mean rating per calendar month (UTC).
select
    strftime(epoch_ms(timestamp), '%Y-%m') as month,
    count(*) as reviews,
    round(avg(rating), 3) as mean_rating
from read_csv($reviews)
group by month
order by month
