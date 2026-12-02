/* Orchestrator – the "nightly batch" of the legacy system.
   Usage:  EXEC etl.usp_Run_LegacyDWH;                                   */
CREATE OR ALTER PROCEDURE etl.usp_Run_LegacyDWH
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @RunID UNIQUEIDENTIFIER = NEWID();

    EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'run', 'STARTED';

    BEGIN TRY
        EXEC dw.usp_Load_DimDate           @RunID = @RunID;
        EXEC dw.usp_Load_DimCustomer       @RunID = @RunID;
        EXEC dw.usp_Load_DimProduct        @RunID = @RunID;
        EXEC dw.usp_Load_FactSalesLine     @RunID = @RunID;
        EXEC dw.usp_Build_AggSalesMonthly  @RunID = @RunID;

        EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'run', 'SUCCEEDED';
    END TRY
    BEGIN CATCH
        DECLARE @msg NVARCHAR(4000) = ERROR_MESSAGE();
        EXEC etl.usp_LogStep @RunID, 'legacy_dwh', 'run', 'FAILED', NULL, @msg;
        THROW;
    END CATCH

    SELECT * FROM etl.JobLog WHERE RunID = @RunID ORDER BY LogID;
END
GO
