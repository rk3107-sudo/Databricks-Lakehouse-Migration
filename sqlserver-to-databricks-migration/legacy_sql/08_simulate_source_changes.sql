/* =====================================================================
   Simulate a day of source-system activity so that the SCD2, Type-1 and
   incremental logic actually has something to do.
   Run it BETWEEN two executions of etl.usp_Run_LegacyDWH, and before the
   second extraction to Databricks.
   ===================================================================== */
SET NOCOUNT ON;

/* 1. Customer attribute changes -> new SCD2 versions */
UPDATE TOP (5) SalesLT.Customer
SET    EmailAddress = UPPER(EmailAddress) + ' ',          -- cleansed back by rule R2 => no new version
       ModifiedDate = GETUTCDATE()
WHERE  CustomerID % 7 = 0;

UPDATE TOP (5) SalesLT.Customer
SET    CompanyName  = CompanyName + ' GmbH',              -- real change => new version
       ModifiedDate = GETUTCDATE()
WHERE  CustomerID % 11 = 0
  AND  CompanyName NOT LIKE '% GmbH';

/* 2. Product price change -> Type-1 overwrite */
UPDATE TOP (3) SalesLT.Product
SET    ListPrice    = ROUND(ListPrice * 1.05, 2),
       ModifiedDate = GETUTCDATE()
WHERE  SellEndDate IS NULL;

/* 3. A new order with two lines -> incremental fact load */
DECLARE @cust INT = (SELECT TOP (1) CustomerID FROM SalesLT.SalesOrderHeader ORDER BY SalesOrderID);
DECLARE @p1 INT   = (SELECT MIN(ProductID) FROM SalesLT.Product WHERE SellEndDate IS NULL);
DECLARE @p2 INT   = (SELECT MAX(ProductID) FROM SalesLT.Product WHERE SellEndDate IS NULL);
DECLARE @order TABLE (SalesOrderID INT);

INSERT INTO SalesLT.SalesOrderHeader (OrderDate, DueDate, CustomerID, ShipMethod)
OUTPUT inserted.SalesOrderID INTO @order
VALUES (GETUTCDATE(), DATEADD(DAY, 7, GETUTCDATE()), @cust, 'CARGO TRANSPORT 5');

INSERT INTO SalesLT.SalesOrderDetail (SalesOrderID, OrderQty, ProductID, UnitPrice)
SELECT o.SalesOrderID, v.qty, v.pid, p.ListPrice
FROM   @order o
CROSS JOIN (VALUES (2, @p1), (1, @p2)) AS v(qty, pid)
JOIN   SalesLT.Product p ON p.ProductID = v.pid;

/* 4. An existing order line is corrected -> fact row must be updated, not duplicated */
UPDATE TOP (1) SalesLT.SalesOrderDetail
SET    OrderQty     = OrderQty + 1,
       ModifiedDate = GETUTCDATE()
WHERE  SalesOrderID = (SELECT MIN(SalesOrderID) FROM SalesLT.SalesOrderHeader);

SELECT 'source changes applied' AS info, (SELECT SalesOrderID FROM @order) AS new_sales_order_id;
