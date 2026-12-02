/* Populate dw.DimDate for a date range (idempotent). */
CREATE OR ALTER PROCEDURE dw.usp_Load_DimDate
    @RunID     UNIQUEIDENTIFIER,
    @StartDate DATE = '2000-01-01',
    @EndDate   DATE = '2030-12-31'
AS
BEGIN
    SET NOCOUNT ON;
    SET DATEFIRST 1;   -- Monday = 1
    DECLARE @rows INT;

    EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'load_dim_date', 'STARTED';

    ;WITH n AS (
        SELECT TOP (DATEDIFF(DAY, @StartDate, @EndDate) + 1)
               ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS i
        FROM sys.all_objects a CROSS JOIN sys.all_objects b
    ), d AS (
        SELECT DATEADD(DAY, i, @StartDate) AS dt FROM n
    )
    INSERT INTO dw.DimDate (DateKey, [Date], [Year], [Quarter], [Month], MonthName, DayOfWeek, IsWeekend)
    SELECT CONVERT(INT, FORMAT(dt, 'yyyyMMdd')),
           dt,
           YEAR(dt),
           DATEPART(QUARTER, dt),
           MONTH(dt),
           DATENAME(MONTH, dt),
           DATEPART(WEEKDAY, dt),
           CASE WHEN DATEPART(WEEKDAY, dt) IN (6, 7) THEN 1 ELSE 0 END
    FROM d
    WHERE NOT EXISTS (SELECT 1 FROM dw.DimDate x WHERE x.[Date] = d.dt);

    SET @rows = @@ROWCOUNT;
    EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'load_dim_date', 'SUCCEEDED', @rows;
END
GO
