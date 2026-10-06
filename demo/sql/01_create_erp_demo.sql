/* mdif demo ERP on Azure SQL Database (T-SQL). Run in the Azure portal Query editor or any SQL client.
   Creates schemas sales + finance with data that exercises every load pattern in demo/project.yaml:
     sales.customers      FULL                     (a few rows with deliberate DQ issues)
     sales.products       FULL
     sales.sales_orders   INCREMENTAL merge        watermark COALESCE(modified_at, created_at)
     sales.order_lines    INCREMENTAL merge        watermark rowversion (row_ver)
     finance.invoices     INCREMENTAL custom query joined to customers
   Safe to re-run: drops and recreates the demo tables. */

IF SCHEMA_ID('sales') IS NULL EXEC('CREATE SCHEMA sales');
IF SCHEMA_ID('finance') IS NULL EXEC('CREATE SCHEMA finance');
GO
DROP TABLE IF EXISTS finance.invoices;
DROP TABLE IF EXISTS sales.order_lines;
DROP TABLE IF EXISTS sales.sales_orders;
DROP TABLE IF EXISTS sales.products;
DROP TABLE IF EXISTS sales.customers;
GO
CREATE TABLE sales.customers (
  customer_id   INT           NOT NULL PRIMARY KEY,
  name          NVARCHAR(100) NULL,
  email         NVARCHAR(200) NULL,
  country_code  CHAR(2)       NULL,
  segment       NVARCHAR(20)  NULL,
  created_at    DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME(),
  modified_at   DATETIME2(3)  NULL
);
CREATE TABLE sales.products (
  product_id    INT           NOT NULL PRIMARY KEY,
  sku           NVARCHAR(20)  NOT NULL,
  name          NVARCHAR(100) NOT NULL,
  category      NVARCHAR(50)  NULL,
  list_price    DECIMAL(18,2) NULL,
  is_active     BIT           NOT NULL DEFAULT 1
);
CREATE TABLE sales.sales_orders (
  order_id      INT           NOT NULL PRIMARY KEY,
  customer_id   INT           NOT NULL,
  order_date    DATE          NOT NULL,
  status        NVARCHAR(20)  NOT NULL,
  channel       NVARCHAR(20)  NULL,
  total_amount  DECIMAL(18,2) NULL,
  created_at    DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME(),
  modified_at   DATETIME2(3)  NULL          -- NULL until first update: COALESCE watermark picks created_at
);
CREATE TABLE sales.order_lines (
  order_id      INT           NOT NULL,
  line_no       INT           NOT NULL,
  product_id    INT           NOT NULL,
  qty           INT           NOT NULL,
  unit_price    DECIMAL(18,2) NOT NULL,
  row_ver       ROWVERSION,
  CONSTRAINT pk_order_lines PRIMARY KEY (order_id, line_no)
);
CREATE TABLE finance.invoices (
  invoice_id    INT           NOT NULL PRIMARY KEY,
  order_id      INT           NOT NULL,
  customer_id   INT           NOT NULL,
  invoice_date  DATE          NOT NULL,
  amount        DECIMAL(18,2) NOT NULL,
  status        NVARCHAR(20)  NOT NULL,
  modified_at   DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

INSERT INTO sales.customers (customer_id, name, email, country_code, segment, created_at) VALUES
 (1, N'Al Noor Trading', N'accounts@alnoor.ae', 'AE', N'enterprise', '2026-09-01T08:00:00'),
 (2, N'Gulf Retail LLC', N'ap@gulfretail.ae', 'AE', N'smb', '2026-09-02T08:00:00'),
 (3, N'Harbor Foods', N'finance@harborfoods.com', 'US', N'enterprise', '2026-09-03T08:00:00'),
 (4, N'Desert Bloom', NULL, 'AE', N'smb', '2026-09-04T08:00:00'),                  -- DQ: missing email
 (5, N'Nordic Supply', N'not-an-email', 'SE', N'smb', '2026-09-05T08:00:00'),      -- DQ: bad email
 (6, NULL, N'buyer@unknown.org', 'XX', N'consumer', '2026-09-06T08:00:00'),        -- DQ: no name, bad country
 (7, N'Oasis Pharma', N'ar@oasispharma.ae', 'AE', N'enterprise', '2026-09-07T08:00:00'),
 (8, N'Atlas Logistics', N'billing@atlas.ma', 'MA', N'smb', '2026-09-08T08:00:00');

INSERT INTO sales.products (product_id, sku, name, category, list_price) VALUES
 (1, N'SKU-100', N'Dates Premium 1kg', N'Food', 45.00),
 (2, N'SKU-101', N'Arabic Coffee 500g', N'Food', 38.50),
 (3, N'SKU-200', N'Office Chair', N'Furniture', 650.00),
 (4, N'SKU-201', N'Standing Desk', N'Furniture', 1450.00),
 (5, N'SKU-300', N'Hand Sanitiser 5L', N'Health', 120.00),
 (6, N'SKU-301', N'Face Masks x50', N'Health', -5.00);                              -- DQ: negative price

-- 200 orders across the last 30 days, with a few deliberate issues
;WITH n AS (SELECT TOP 200 ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i FROM sys.all_objects)
INSERT INTO sales.sales_orders (order_id, customer_id, order_date, status, channel, total_amount, created_at)
SELECT 1000 + i,
       CASE WHEN i % 50 = 0 THEN 99 ELSE 1 + (i % 8) END,                            -- DQ: customer 99 does not exist
       DATEADD(DAY, -(i % 30), CAST(SYSUTCDATETIME() AS DATE)),
       CASE i % 4 WHEN 0 THEN N'new' WHEN 1 THEN N'paid' WHEN 2 THEN N'shipped' ELSE N'closed' END,
       CASE i % 3 WHEN 0 THEN N'web' WHEN 1 THEN N'store' ELSE N'partner' END,
       CASE WHEN i % 37 = 0 THEN -10.00 ELSE CAST(50 + (i * 7) % 900 AS DECIMAL(18,2)) END,  -- DQ: negative total
       DATEADD(MINUTE, -i * 30, SYSUTCDATETIME())
FROM n;

INSERT INTO sales.order_lines (order_id, line_no, product_id, qty, unit_price)
SELECT o.order_id, l.line_no, 1 + ((o.order_id + l.line_no) % 6), 1 + (o.order_id % 5), p.list_price
FROM sales.sales_orders o
CROSS JOIN (VALUES (1), (2)) AS l(line_no)
JOIN sales.products p ON p.product_id = 1 + ((o.order_id + l.line_no) % 6);

INSERT INTO finance.invoices (invoice_id, order_id, customer_id, invoice_date, amount, status, modified_at)
SELECT 5000 + o.order_id - 1000, o.order_id, o.customer_id, o.order_date, ISNULL(o.total_amount, 0),
       CASE WHEN o.status IN (N'paid', N'closed') THEN N'paid' ELSE N'open' END, o.created_at
FROM sales.sales_orders o WHERE o.status <> N'new';
GO

SELECT 'customers' AS t, COUNT(*) AS n FROM sales.customers UNION ALL
SELECT 'products', COUNT(*) FROM sales.products UNION ALL
SELECT 'sales_orders', COUNT(*) FROM sales.sales_orders UNION ALL
SELECT 'order_lines', COUNT(*) FROM sales.order_lines UNION ALL
SELECT 'invoices', COUNT(*) FROM finance.invoices;
