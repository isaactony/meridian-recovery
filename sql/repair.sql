-- Way 3: correct only the rows the bad file touched, while the warehouse stays in use.
-- Needs before_incident.fact_sales (a clone from just before the bad load) and the corrected file in stg.
-- {bad_day} is the date of the bad file.

-- name: keep_real_changes
-- Products that really changed that day keep their new version, with the values of the corrected file.
UPDATE d
SET unit_cost = s.unit_cost, list_price = s.list_price, category = s.category, subcategory = s.subcategory
FROM dw.dim_product AS d
JOIN stg.v_products AS s ON s.product_id = d.product_id
WHERE d.valid_from = '{bad_day}';

-- name: repoint_sales
-- Sales of the other products go back to the version before.
UPDATE f
SET product_sk = prev.product_sk
FROM dw.fact_sales AS f
JOIN dw.dim_product AS bad ON bad.product_sk = f.product_sk AND bad.valid_from = '{bad_day}'
JOIN dw.dim_product AS prev ON prev.product_id = bad.product_id AND prev.valid_to = bad.valid_from
WHERE NOT EXISTS (SELECT 1 FROM stg.products AS s WHERE TRIM(s.product_id) = bad.product_id);

-- name: reopen_versions
-- The version before takes over the end date of the wrong one, whether that is open or was closed by a later file.
UPDATE prev
SET valid_to = bad.valid_to, is_current = bad.is_current
FROM dw.dim_product AS prev
JOIN dw.dim_product AS bad ON bad.product_id = prev.product_id AND bad.valid_from = prev.valid_to
WHERE bad.valid_from = '{bad_day}'
  AND NOT EXISTS (SELECT 1 FROM stg.products AS s WHERE TRIM(s.product_id) = bad.product_id);

-- name: delete_wrong_versions
DELETE bad
FROM dw.dim_product AS bad
WHERE bad.valid_from = '{bad_day}'
  AND NOT EXISTS (SELECT 1 FROM stg.products AS s WHERE TRIM(s.product_id) = bad.product_id);

-- name: recalculate_profit
UPDATE f
SET cost_amount = f.quantity * p.unit_cost,
    gross_profit = f.net_sales - f.quantity * p.unit_cost
FROM dw.fact_sales AS f
JOIN dw.dim_product AS p ON p.product_sk = f.product_sk
WHERE f.order_date >= '{bad_day}';

-- name: bring_back_orders
-- Every line that existed before the bad load and is gone now. Orders that were really cancelled come back too,
-- and so does the old status of orders that changed since. Applying the later files again settles both.
INSERT INTO dw.fact_sales
SELECT b.*
FROM before_incident.fact_sales AS b
WHERE NOT EXISTS (SELECT 1 FROM dw.fact_sales AS f WHERE f.order_id = b.order_id AND f.line_number = b.line_number);
