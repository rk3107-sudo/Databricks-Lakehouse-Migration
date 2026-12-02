/* =====================================================================
   dw.usp_Build_AggSalesMonthly  –  full rebuild of the monthly aggregate
   Business rules:
     A1 Grain: YearMonth x ParentCategoryName x CountryRegion
     A2 Customer attributes are taken from the version valid at order time
        (i.e. via the fact's CustomerKey), unknown country -> 'Unknown'
     A3 Revenue = SUM(LineTotal), OrderCount = distinct SalesOrderID
   ===================================================================== */
CREATE OR ALTER PROCEDURE dw.usp_Build_AggSalesMonthly
    @RunID UNIQUEIDENTIFIER
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    DECLARE @rows INT, @msg NVARCHAR(4000);

    EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'build_agg_sales_monthly', 'STARTED';

    BEGIN TRY
        BEGIN TRANSACTION;

        TRUNCATE TABLE dw.AggSalesMonthly;

        INSERT INTO dw.AggSalesMonthly
               (YearMonth, ParentCategoryName, CountryRegion, OrderCount, Quantity, Revenue)
        SELECT  f.OrderDateKey / 100                          AS YearMonth,             -- A1
                COALESCE(p.ParentCategoryName, 'Unknown')     AS ParentCategoryName,
                COALESCE(c.CountryRegion, 'Unknown')          AS CountryRegion,         -- A2
                COUNT(DISTINCT f.SalesOrderID)                AS OrderCount,            -- A3
                SUM(CAST(f.OrderQty AS INT))                  AS Quantity,
                SUM(f.LineTotal)                              AS Revenue
        FROM    dw.FactSalesLine f
        JOIN    dw.DimProduct  p ON p.ProductKey  = f.ProductKey
        JOIN    dw.DimCustomer c ON c.CustomerKey = f.CustomerKey
        GROUP BY f.OrderDateKey / 100,
                 COALESCE(p.ParentCategoryName, 'Unknown'),
                 COALESCE(c.CountryRegion, 'Unknown');
        SET @rows = @@ROWCOUNT;

        COMMIT TRANSACTION;
        EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'build_agg_sales_monthly', 'SUCCEEDED', @rows;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        SET @msg = ERROR_MESSAGE();
        EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'build_agg_sales_monthly', 'FAILED', NULL, @msg;
        THROW;
    END CATCH
END
GO
