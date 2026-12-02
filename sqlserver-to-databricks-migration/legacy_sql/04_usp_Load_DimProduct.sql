/* =====================================================================
   dw.usp_Load_DimProduct  –  SCD Type 1 (MERGE / upsert)
   Business rules:
     P1 CategoryName       = product's own category
     P2 ParentCategoryName = parent category, falls back to own category
     P3 IsActive           = SellEndDate IS NULL AND DiscontinuedDate IS NULL
     P4 Only rows whose attributes really changed are updated
   ===================================================================== */
CREATE OR ALTER PROCEDURE dw.usp_Load_DimProduct
    @RunID UNIQUEIDENTIFIER
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    DECLARE @now DATETIME2(3) = SYSUTCDATETIME();
    DECLARE @rows INT, @msg NVARCHAR(4000);
    DECLARE @actions TABLE (act NVARCHAR(10));

    EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'load_dim_product', 'STARTED';

    BEGIN TRY
        BEGIN TRANSACTION;

        MERGE dw.DimProduct AS t
        USING (
            SELECT  p.ProductID,
                    p.Name                         AS ProductName,
                    p.ProductNumber,
                    p.Color,
                    c.Name                         AS CategoryName,          -- P1
                    COALESCE(pc.Name, c.Name)      AS ParentCategoryName,    -- P2
                    p.StandardCost,
                    p.ListPrice,
                    CAST(CASE WHEN p.SellEndDate IS NULL AND p.DiscontinuedDate IS NULL
                              THEN 1 ELSE 0 END AS BIT) AS IsActive          -- P3
            FROM    SalesLT.Product p
            LEFT JOIN SalesLT.ProductCategory c  ON c.ProductCategoryID  = p.ProductCategoryID
            LEFT JOIN SalesLT.ProductCategory pc ON pc.ProductCategoryID = c.ParentProductCategoryID
        ) AS s
        ON t.ProductID = s.ProductID
        WHEN MATCHED AND EXISTS (                                              -- P4
                SELECT s.ProductName, s.ProductNumber, s.Color, s.CategoryName, s.ParentCategoryName,
                       s.StandardCost, s.ListPrice, s.IsActive
                EXCEPT
                SELECT t.ProductName, t.ProductNumber, t.Color, t.CategoryName, t.ParentCategoryName,
                       t.StandardCost, t.ListPrice, t.IsActive)
            THEN UPDATE SET
                 t.ProductName = s.ProductName, t.ProductNumber = s.ProductNumber, t.Color = s.Color,
                 t.CategoryName = s.CategoryName, t.ParentCategoryName = s.ParentCategoryName,
                 t.StandardCost = s.StandardCost, t.ListPrice = s.ListPrice, t.IsActive = s.IsActive,
                 t.UpdatedAt = @now
        WHEN NOT MATCHED BY TARGET
            THEN INSERT (ProductID, ProductName, ProductNumber, Color, CategoryName, ParentCategoryName,
                         StandardCost, ListPrice, IsActive, UpdatedAt)
                 VALUES (s.ProductID, s.ProductName, s.ProductNumber, s.Color, s.CategoryName, s.ParentCategoryName,
                         s.StandardCost, s.ListPrice, s.IsActive, @now)
        OUTPUT $action INTO @actions;

        COMMIT TRANSACTION;

        SELECT @rows = COUNT(*) FROM @actions;
        SELECT @msg = CONCAT('inserted=', SUM(CASE WHEN act = 'INSERT' THEN 1 ELSE 0 END),
                             '; updated=', SUM(CASE WHEN act = 'UPDATE' THEN 1 ELSE 0 END))
        FROM @actions;
        EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'load_dim_product', 'SUCCEEDED', @rows, @msg;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        SET @msg = ERROR_MESSAGE();
        EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'load_dim_product', 'FAILED', NULL, @msg;
        THROW;
    END CATCH
END
GO
