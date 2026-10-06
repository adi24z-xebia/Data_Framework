-- Simulate source activity between two loads (Runs page: "Simulate source changes", or notebook).
-- Each run: 10 paid orders are shipped (modified_at moves -> merged into Bronze, not duplicated), 5 new orders
-- with lines arrive (created_at only -> picked up through the COALESCE watermark), 3 order lines change,
-- 5 open invoices are paid, and one new customer with a missing email appears.

MERGE INTO ${src}.sales_orders AS t
USING (SELECT order_id FROM ${src}.sales_orders WHERE status = 'paid' ORDER BY order_id LIMIT 10) AS s
ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET t.status = 'shipped', t.modified_at = current_timestamp();

INSERT INTO ${src}.sales_orders
SELECT CAST(m.mx + id AS INT), CAST(1 + id AS INT), current_date(), 'new', 'web',
       CAST(100 * id AS DECIMAL(18,2)), current_timestamp(), CAST(NULL AS TIMESTAMP)
FROM range(1, 6) CROSS JOIN (SELECT max(order_id) AS mx FROM ${src}.sales_orders) m;

INSERT INTO ${src}.order_lines
SELECT o.order_id, 1, 2, 3, CAST(38.50 AS DECIMAL(18,2)), current_timestamp()
FROM ${src}.sales_orders o
LEFT ANTI JOIN ${src}.order_lines l ON l.order_id = o.order_id;

MERGE INTO ${src}.order_lines AS t
USING (SELECT order_id, line_no FROM ${src}.order_lines WHERE order_id < 1100 ORDER BY order_id, line_no LIMIT 3) AS s
ON t.order_id = s.order_id AND t.line_no = s.line_no
WHEN MATCHED THEN UPDATE SET t.qty = t.qty + 1, t.modified_at = current_timestamp();

MERGE INTO ${src}.invoices AS t
USING (SELECT invoice_id FROM ${src}.invoices WHERE status = 'open' ORDER BY invoice_id LIMIT 5) AS s
ON t.invoice_id = s.invoice_id
WHEN MATCHED THEN UPDATE SET t.status = 'paid', t.modified_at = current_timestamp();

INSERT INTO ${src}.customers
SELECT CAST(m.mx + 1 AS INT), concat('New Customer ', CAST(m.mx + 1 AS STRING)), CAST(NULL AS STRING), 'AE', 'smb',
       current_timestamp(), CAST(NULL AS TIMESTAMP)
FROM (SELECT max(customer_id) AS mx FROM ${src}.customers) m;
