/* Run between two mdif loads to show incremental behaviour:
   - updates 10 orders (modified_at moves -> merged into Bronze, not duplicated)
   - inserts 5 new orders with lines (created_at only -> picked up via the COALESCE watermark)
   - changes 3 order lines (rowversion bumps automatically)
   - pays 5 open invoices                                                              */
UPDATE TOP (10) sales.sales_orders
SET status = N'shipped', modified_at = SYSUTCDATETIME()
WHERE status = N'paid';

DECLARE @next INT = (SELECT MAX(order_id) FROM sales.sales_orders);
INSERT INTO sales.sales_orders (order_id, customer_id, order_date, status, channel, total_amount, created_at)
SELECT @next + v.i, 1 + v.i, CAST(SYSUTCDATETIME() AS DATE), N'new', N'web', 100.00 * v.i, SYSUTCDATETIME()
FROM (VALUES (1), (2), (3), (4), (5)) AS v(i);

INSERT INTO sales.order_lines (order_id, line_no, product_id, qty, unit_price)
SELECT o.order_id, 1, 2, 3, 38.50 FROM sales.sales_orders o WHERE o.order_id > @next;

UPDATE TOP (3) sales.order_lines SET qty = qty + 1 WHERE order_id < 1100;

UPDATE TOP (5) finance.invoices SET status = N'paid', modified_at = SYSUTCDATETIME() WHERE status = N'open';

SELECT 'orders changed since 10 min' AS what, COUNT(*) AS n FROM sales.sales_orders
WHERE COALESCE(modified_at, created_at) > DATEADD(MINUTE, -10, SYSUTCDATETIME());
