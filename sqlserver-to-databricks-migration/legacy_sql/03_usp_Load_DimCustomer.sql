/* =====================================================================
   dw.usp_Load_DimCustomer  –  SCD Type 2
   Business rules (must be reproduced 1:1 in Databricks and dbt):
     R1 FullName      = FirstName + MiddleName + LastName, NULL parts skipped
     R2 EmailAddress  = lower-case, trimmed
     R3 SalesPerson   = 'adventure-works\' prefix removed
     R4 Address       = 'Main Office' address if present, else lowest AddressID
     R5 Change detect = SHA2_256 over tracked columns (NULL -> '~')
     R6 First version of a customer is valid from 1900-01-01 so historic
        orders can be joined point-in-time; later versions start at load time
     R7 Customers deleted in the source are NOT expired (known legacy gap)
   ===================================================================== */
CREATE OR ALTER PROCEDURE dw.usp_Load_DimCustomer
    @RunID UNIQUEIDENTIFIER
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    DECLARE @now DATETIME2(3) = SYSUTCDATETIME();
    DECLARE @expired INT = 0, @inserted INT = 0, @msg NVARCHAR(4000);

    EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'load_dim_customer', 'STARTED';

    BEGIN TRY
        /* ---- 1. Build the cleansed source set ---- */
        IF OBJECT_ID('tempdb..#src') IS NOT NULL DROP TABLE #src;

        SELECT  x.*,
                HASHBYTES('SHA2_256', CONCAT(                                           -- R5
                    ISNULL(x.FullName, '~'),     '|', ISNULL(x.CompanyName, '~'), '|',
                    ISNULL(x.EmailAddress, '~'), '|', ISNULL(x.SalesPerson, '~'), '|',
                    ISNULL(x.City, '~'),         '|', ISNULL(x.CountryRegion, '~'))) AS RowHash
        INTO    #src
        FROM (
            SELECT  c.CustomerID,
                    LTRIM(RTRIM(CONCAT_WS(' ', c.FirstName, c.MiddleName, c.LastName)))   AS FullName,     -- R1
                    c.CompanyName,
                    LOWER(LTRIM(RTRIM(c.EmailAddress)))                                    AS EmailAddress, -- R2
                    REPLACE(c.SalesPerson, 'adventure-works\', '')                         AS SalesPerson,  -- R3
                    a.City,
                    a.CountryRegion
            FROM    SalesLT.Customer c
            OUTER APPLY (                                                                   -- R4
                    SELECT TOP (1) ad.City, ad.CountryRegion
                    FROM   SalesLT.CustomerAddress ca
                    JOIN   SalesLT.Address ad ON ad.AddressID = ca.AddressID
                    WHERE  ca.CustomerID = c.CustomerID
                    ORDER BY CASE WHEN ca.AddressType = 'Main Office' THEN 0 ELSE 1 END, ca.AddressID
            ) a
        ) x;

        BEGIN TRANSACTION;

        /* ---- 2. Expire changed current rows ---- */
        UPDATE d
        SET    d.EffectiveTo = @now,
               d.IsCurrent   = 0
        FROM   dw.DimCustomer d
        JOIN   #src s ON s.CustomerID = d.CustomerID
        WHERE  d.IsCurrent = 1
          AND  d.RowHash <> s.RowHash;
        SET @expired = @@ROWCOUNT;

        /* ---- 3. Insert new + changed versions ---- */
        INSERT INTO dw.DimCustomer
               (CustomerID, FullName, CompanyName, EmailAddress, SalesPerson, City, CountryRegion,
                RowHash, EffectiveFrom, EffectiveTo, IsCurrent)
        SELECT  s.CustomerID, s.FullName, s.CompanyName, s.EmailAddress, s.SalesPerson, s.City, s.CountryRegion,
                s.RowHash,
                CASE WHEN EXISTS (SELECT 1 FROM dw.DimCustomer h WHERE h.CustomerID = s.CustomerID)
                     THEN @now ELSE '1900-01-01' END,                                   -- R6
                '9999-12-31',
                1
        FROM    #src s
        WHERE   NOT EXISTS (SELECT 1 FROM dw.DimCustomer d
                            WHERE d.CustomerID = s.CustomerID AND d.IsCurrent = 1);
        SET @inserted = @@ROWCOUNT;

        COMMIT TRANSACTION;

        SET @msg = CONCAT('expired=', @expired, '; inserted=', @inserted);
        EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'load_dim_customer', 'SUCCEEDED', @inserted, @msg;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        SET @msg = ERROR_MESSAGE();
        EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'load_dim_customer', 'FAILED', NULL, @msg;
        THROW;
    END CATCH
END
GO
