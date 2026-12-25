-- What did the load change that it should not have? {before} is a moment just before the suspect load, in UTC.
-- FOR TIMESTAMP AS OF covers a whole statement, so "then" and "now" are two queries that Python puts side by side.

-- sales by day, run once with the hint and once without it
-- name: sales_by_day
SELECT order_date, COUNT(*) AS lines, COUNT(DISTINCT order_id) AS orders, SUM(net_sales) AS net_sales,
       SUM(gross_profit) AS gross_profit
FROM dw.fact_sales
GROUP BY order_date;

-- margin by day, the number that gives the wrong costs away
-- name: margin_by_day
SELECT order_date, SUM(net_sales) AS net_sales, SUM(gross_profit) AS gross_profit,
       CAST(100.0 * SUM(gross_profit) / SUM(net_sales) AS decimal(5,1)) AS margin_pct
FROM dw.fact_sales
WHERE order_date >= '2025-12-29'
GROUP BY order_date
ORDER BY order_date;

-- product versions by the day they started
-- name: product_versions
SELECT valid_from, COUNT(*) AS versions
FROM dw.dim_product
GROUP BY valid_from
ORDER BY valid_from;
