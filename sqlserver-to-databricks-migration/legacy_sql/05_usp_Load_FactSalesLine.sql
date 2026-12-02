/* =====================================================================
   dw.usp_Load_FactSalesLine  –  incremental fact load with watermark
   Business rules:
     F1 Candidate rows: header OR detail ModifiedDate > watermark
     F2 CustomerKey is looked up point-in-time:
          EffectiveFrom <= OrderDate < EffectiveTo
     F3 Rows are rejected (etl.DQ_Rejects) when
          - no matching customer version or product, or
          - OrderQty <= 0 or UnitPrice < 0
     F4 Valid rows are upserted on (SalesOrderID, SalesOrderDetailID)
     F5 New watermark = max ModifiedDate of ALL candidates
        (rejected rows are not retried – known legacy gap)
   ===================================================================== */
CREATE OR ALTER PROCEDURE dw.usp_Load_FactSalesLine
    @RunID UNIQUEIDENTIFIER
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    DECLARE @now DATETIME2(3) = SYSUTCDATETIME();
    DECLARE @wm DATETIME2(3), @newWm DATETIME2(3);
    DECLARE @loaded INT = 0, @rejected INT = 0, @msg NVARCHAR(4000);

    EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'load_fact_sales_line', 'STARTED';

    BEGIN TRY
        SELECT @wm = LastModified FROM etl.Watermark WHERE TableName = 'FactSalesLine';
        IF @wm IS NULL SET @wm = '1900-01-01';

        /* ---- 1. Candidate rows (F1) ---- */
        IF OBJECT_ID('tempdb..#cand') IS NOT NULL DROP TABLE #cand;

        SELECT  d.SalesOrderID,
                d.SalesOrderDetailID,
                h.OrderDate,
                h.CustomerID,
                d.ProductID,
                d.OrderQty,
                d.UnitPrice,
                d.UnitPriceDiscount,
                d.LineTotal,
                CASE WHEN h.ModifiedDate > d.ModifiedDate THEN h.ModifiedDate ELSE d.ModifiedDate END AS SourceModifiedDate
        INTO    #cand
        FROM    SalesLT.SalesOrderDetail d
        JOIN    SalesLT.SalesOrderHeader h ON h.SalesOrderID = d.SalesOrderID
        WHERE   h.ModifiedDate > @wm OR d.ModifiedDate > @wm;

        SELECT @newWm = MAX(SourceModifiedDate) FROM #cand;                        -- F5

        /* ---- 2. Key lookups (F2) ---- */
        IF OBJECT_ID('tempdb..#keyed') IS NOT NULL DROP TABLE #keyed;

        SELECT  c.*,
                CONVERT(INT, FORMAT(c.OrderDate, 'yyyyMMdd')) AS OrderDateKey,
                dc.CustomerKey,
                dp.ProductKey
        INTO    #keyed
        FROM    #cand c
        LEFT JOIN dw.DimCustomer dc
               ON dc.CustomerID = c.CustomerID
              AND c.OrderDate >= dc.EffectiveFrom
              AND c.OrderDate <  dc.EffectiveTo
        LEFT JOIN dw.DimProduct dp
               ON dp.ProductID = c.ProductID;

        BEGIN TRANSACTION;

        /* ---- 3. Rejects (F3) ---- */
        INSERT INTO etl.DQ_Rejects (RunID, SourceTable, BusinessKey, Reason)
        SELECT  @RunID,
                'SalesLT.SalesOrderDetail',
                CONCAT(SalesOrderID, '-', SalesOrderDetailID),
                CONCAT_WS('; ',
                    CASE WHEN CustomerKey IS NULL THEN 'missing customer version' END,
                    CASE WHEN ProductKey  IS NULL THEN 'missing product' END,
                    CASE WHEN OrderQty   <= 0     THEN 'non-positive quantity' END,
                    CASE WHEN UnitPrice  <  0     THEN 'negative unit price' END)
        FROM    #keyed
        WHERE   CustomerKey IS NULL OR ProductKey IS NULL OR OrderQty <= 0 OR UnitPrice < 0;
        SET @rejected = @@ROWCOUNT;

        /* ---- 4. Upsert valid rows (F4) ---- */
        MERGE dw.FactSalesLine AS t
        USING (
            SELECT * FROM #keyed
            WHERE CustomerKey IS NOT NULL AND ProductKey IS NOT NULL
              AND OrderQty > 0 AND UnitPrice >= 0
        ) AS s
        ON  t.SalesOrderID = s.SalesOrderID AND t.SalesOrderDetailID = s.SalesOrderDetailID
        WHEN MATCHED THEN UPDATE SET
             t.OrderDateKey = s.OrderDateKey, t.CustomerKey = s.CustomerKey, t.ProductKey = s.ProductKey,
             t.OrderQty = s.OrderQty, t.UnitPrice = s.UnitPrice, t.UnitPriceDiscount = s.UnitPriceDiscount,
             t.LineTotal = s.LineTotal, t.SourceModifiedDate = s.SourceModifiedDate, t.LoadedAt = @now
        WHEN NOT MATCHED THEN INSERT
             (SalesOrderID, SalesOrderDetailID, OrderDateKey, CustomerKey, ProductKey, OrderQty,
              UnitPrice, UnitPriceDiscount, LineTotal, SourceModifiedDate, LoadedAt)
             VALUES (s.SalesOrderID, s.SalesOrderDetailID, s.OrderDateKey, s.CustomerKey, s.ProductKey, s.OrderQty,
                     s.UnitPrice, s.UnitPriceDiscount, s.LineTotal, s.SourceModifiedDate, @now);
        SET @loaded = @@ROWCOUNT;

        /* ---- 5. Move watermark ---- */
        IF @newWm IS NOT NULL
        BEGIN
            MERGE etl.Watermark AS t
            USING (SELECT 'FactSalesLine' AS TableName, @newWm AS LastModified) AS s
            ON t.TableName = s.TableName
            WHEN MATCHED THEN UPDATE SET LastModified = s.LastModified
            WHEN NOT MATCHED THEN INSERT (TableName, LastModified) VALUES (s.TableName, s.LastModified);
        END

        COMMIT TRANSACTION;

        SET @msg = CONCAT('watermark_from=', CONVERT(NVARCHAR(30), @wm, 126),
                          '; loaded=', @loaded, '; rejected=', @rejected);
        EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'load_fact_sales_line', 'SUCCEEDED', @loaded, @msg;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        SET @msg = ERROR_MESSAGE();
        EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'load_fact_sales_line', 'FAILED', NULL, @msg;
        THROW;
    END CATCH
END
GO
