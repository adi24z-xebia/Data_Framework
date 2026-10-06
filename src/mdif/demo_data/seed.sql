-- mdif demo ERP source, inside Databricks (no external database needed). Spark SQL / Databricks SQL.
-- ${src} is the demo source schema, e.g. `workspace`.`mdif_demo_erp`. Idempotent: tables are created if
-- missing and filled only when empty, so re-running Deploy never duplicates or resets the demo data.
-- Deliberate quality problems: missing / bad emails, unknown country, negative price, orders for a customer
-- that does not exist (99), negative order totals.

CREATE SCHEMA IF NOT EXISTS ${src} COMMENT 'mdif demo ERP source data';

CREATE TABLE IF NOT EXISTS ${src}.customers (
  customer_id INT, name STRING, email STRING, country_code STRING, segment STRING,
  created_at TIMESTAMP, modified_at TIMESTAMP
) COMMENT 'mdif demo: customers';

INSERT INTO ${src}.customers
SELECT * FROM VALUES
  (1, 'Al Noor Trading', 'accounts@alnoor.ae', 'AE', 'enterprise', TIMESTAMP'2026-09-01 08:00:00', CAST(NULL AS TIMESTAMP)),
  (2, 'Gulf Retail LLC', 'ap@gulfretail.ae', 'AE', 'smb', TIMESTAMP'2026-09-02 08:00:00', CAST(NULL AS TIMESTAMP)),
  (3, 'Harbor Foods', 'finance@harborfoods.com', 'US', 'enterprise', TIMESTAMP'2026-09-03 08:00:00', CAST(NULL AS TIMESTAMP)),
  (4, 'Desert Bloom', CAST(NULL AS STRING), 'AE', 'smb', TIMESTAMP'2026-09-04 08:00:00', CAST(NULL AS TIMESTAMP)),
  (5, 'Nordic Supply', 'not-an-email', 'SE', 'smb', TIMESTAMP'2026-09-05 08:00:00', CAST(NULL AS TIMESTAMP)),
  (6, CAST(NULL AS STRING), 'buyer@unknown.org', 'XX', 'consumer', TIMESTAMP'2026-09-06 08:00:00', CAST(NULL AS TIMESTAMP)),
  (7, 'Oasis Pharma', 'ar@oasispharma.ae', 'AE', 'enterprise', TIMESTAMP'2026-09-07 08:00:00', CAST(NULL AS TIMESTAMP)),
  (8, 'Atlas Logistics', 'billing@atlas.ma', 'MA', 'smb', TIMESTAMP'2026-09-08 08:00:00', CAST(NULL AS TIMESTAMP))
  AS v(customer_id, name, email, country_code, segment, created_at, modified_at)
WHERE NOT EXISTS (SELECT 1 FROM ${src}.customers);

CREATE TABLE IF NOT EXISTS ${src}.products (
  product_id INT, sku STRING, name STRING, category STRING, list_price DECIMAL(18,2), is_active BOOLEAN
) COMMENT 'mdif demo: products';

INSERT INTO ${src}.products
SELECT product_id, sku, name, category, CAST(list_price AS DECIMAL(18,2)), is_active FROM VALUES
  (1, 'SKU-100', 'Dates Premium 1kg', 'Food', 45.00, true),
  (2, 'SKU-101', 'Arabic Coffee 500g', 'Food', 38.50, true),
  (3, 'SKU-200', 'Office Chair', 'Furniture', 650.00, true),
  (4, 'SKU-201', 'Standing Desk', 'Furniture', 1450.00, true),
  (5, 'SKU-300', 'Hand Sanitiser 5L', 'Health', 120.00, true),
  (6, 'SKU-301', 'Face Masks x50', 'Health', -5.00, true)
  AS v(product_id, sku, name, category, list_price, is_active)
WHERE NOT EXISTS (SELECT 1 FROM ${src}.products);

CREATE TABLE IF NOT EXISTS ${src}.sales_orders (
  order_id INT, customer_id INT, order_date DATE, status STRING, channel STRING, total_amount DECIMAL(18,2),
  created_at TIMESTAMP, modified_at TIMESTAMP
) COMMENT 'mdif demo: sales orders (modified_at NULL until first change; watermark COALESCE(modified_at, created_at))';

INSERT INTO ${src}.sales_orders
SELECT CAST(1000 + id AS INT),
       CAST(CASE WHEN id % 50 = 0 THEN 99 ELSE 1 + id % 8 END AS INT),
       date_sub(current_date(), CAST(id % 30 AS INT)),
       CASE id % 4 WHEN 0 THEN 'new' WHEN 1 THEN 'paid' WHEN 2 THEN 'shipped' ELSE 'closed' END,
       CASE id % 3 WHEN 0 THEN 'web' WHEN 1 THEN 'store' ELSE 'partner' END,
       CAST(CASE WHEN id % 37 = 0 THEN -10 ELSE 50 + (id * 7) % 900 END AS DECIMAL(18,2)),
       timestampadd(MINUTE, CAST(-id * 30 AS INT), date_trunc('HOUR', current_timestamp())),
       CAST(NULL AS TIMESTAMP)
FROM range(1, 201)
WHERE NOT EXISTS (SELECT 1 FROM ${src}.sales_orders);

CREATE TABLE IF NOT EXISTS ${src}.order_lines (
  order_id INT, line_no INT, product_id INT, qty INT, unit_price DECIMAL(18,2), modified_at TIMESTAMP
) COMMENT 'mdif demo: order lines';

INSERT INTO ${src}.order_lines
SELECT o.order_id, l.line_no, p.product_id, CAST(1 + o.order_id % 5 AS INT), p.list_price, o.created_at
FROM ${src}.sales_orders o
CROSS JOIN (SELECT * FROM VALUES (1), (2) AS t(line_no)) l
JOIN ${src}.products p ON p.product_id = 1 + ((o.order_id + l.line_no) % 6)
WHERE NOT EXISTS (SELECT 1 FROM ${src}.order_lines);

CREATE TABLE IF NOT EXISTS ${src}.invoices (
  invoice_id INT, order_id INT, customer_id INT, invoice_date DATE, amount DECIMAL(18,2), status STRING,
  modified_at TIMESTAMP
) COMMENT 'mdif demo: invoices';

INSERT INTO ${src}.invoices
SELECT CAST(5000 + o.order_id - 1000 AS INT), o.order_id, o.customer_id, o.order_date,
       coalesce(o.total_amount, CAST(0 AS DECIMAL(18,2))),
       CASE WHEN o.status IN ('paid', 'closed') THEN 'paid' ELSE 'open' END, o.created_at
FROM ${src}.sales_orders o
WHERE o.status <> 'new' AND NOT EXISTS (SELECT 1 FROM ${src}.invoices);
