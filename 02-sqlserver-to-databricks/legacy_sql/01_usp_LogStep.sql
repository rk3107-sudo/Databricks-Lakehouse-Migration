/* Step-level logging used by every legacy procedure. */
CREATE OR ALTER PROCEDURE etl.usp_LogStep
    @RunID        UNIQUEIDENTIFIER,
    @JobName      NVARCHAR(100),
    @StepName     NVARCHAR(100),
    @Status       NVARCHAR(20),
    @RowsAffected INT            = NULL,
    @Message      NVARCHAR(4000) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO etl.JobLog (RunID, JobName, StepName, Status, RowsAffected, Message)
    VALUES (@RunID, @JobName, @StepName, @Status, @RowsAffected, @Message);
END
GO
