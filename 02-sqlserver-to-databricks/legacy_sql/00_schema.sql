/* =====================================================================
   LEGACY DATA WAREHOUSE  –  schema objects
   Target : Azure SQL Database (free offer) with the AdventureWorksLT sample
   Purpose: recreate a typical "stored-procedure DWH" that we will later
            migrate to Databricks (PySpark + Delta) and dbt.
   Run    : Azure Portal -> SQL database -> Query editor, or
            python scripts/deploy_legacy_sql.py  (from a Codespace)
   ===================================================================== */

IF SCHEMA_ID('etl') IS NULL EXEC('CREATE SCHEMA etl');
GO
IF SCHEMA_ID('dw') IS NULL EXEC('CREATE SCHEMA dw');
GO

/* ---------- ETL control tables ---------- */
IF OBJECT_ID('etl.JobLog') IS NULL
CREATE TABLE etl.JobLog (
    LogID        INT IDENTITY(1,1) PRIMARY KEY,
    RunID        UNIQUEIDENTIFIER NOT NULL,
    JobName      NVARCHAR(100)    NOT NULL,
    StepName     NVARCHAR(100)    NOT NULL,
    Status       NVARCHAR(20)     NOT NULL,      -- STARTED / SUCCEEDED / FAILED
    RowsAffected INT              NULL,
    Message      NVARCHAR(4000)   NULL,
    LoggedAt     DATETIME2(3)     NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID('etl.Watermark') IS NULL
CREATE TABLE etl.Watermark (
    TableName    NVARCHAR(100) PRIMARY KEY,
    LastModified DATETIME2(3)  NOT NULL
);
GO

IF OBJECT_ID('etl.DQ_Rejects') IS NULL
CREATE TABLE etl.DQ_Rejects (
    RejectID     INT IDENTITY(1,1) PRIMARY KEY,
    RunID        UNIQUEIDENTIFIER NOT NULL,
    SourceTable  NVARCHAR(100)    NOT NULL,
    BusinessKey  NVARCHAR(200)    NOT NULL,
    Reason       NVARCHAR(400)    NOT NULL,
    RejectedAt   DATETIME2(3)     NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

/* ---------- Dimensional model ---------- */
IF OBJECT_ID('dw.DimDate') IS NULL
CREATE TABLE dw.DimDate (
    DateKey     INT          PRIMARY KEY,           -- yyyymmdd
    [Date]      DATE         NOT NULL,
    [Year]      SMALLINT     NOT NULL,
    [Quarter]   TINYINT      NOT NULL,
    [Month]     TINYINT      NOT NULL,
    MonthName   NVARCHAR(20) NOT NULL,
    DayOfWeek   TINYINT      NOT NULL,             -- 1 = Monday
    IsWeekend   BIT          NOT NULL
);
GO

/* SCD Type 2 */
IF OBJECT_ID('dw.DimCustomer') IS NULL
CREATE TABLE dw.DimCustomer (
    CustomerKey    INT IDENTITY(1,1) PRIMARY KEY,
    CustomerID     INT            NOT NULL,
    FullName       NVARCHAR(200)  NOT NULL,
    CompanyName    NVARCHAR(128)  NULL,
    EmailAddress   NVARCHAR(50)   NULL,
    SalesPerson    NVARCHAR(256)  NULL,
    City           NVARCHAR(30)   NULL,
    CountryRegion  NVARCHAR(50)   NULL,
    RowHash        VARBINARY(32)  NOT NULL,
    EffectiveFrom  DATETIME2(3)   NOT NULL,
    EffectiveTo    DATETIME2(3)   NOT NULL,
    IsCurrent      BIT            NOT NULL
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_DimCustomer_BK')
CREATE INDEX IX_DimCustomer_BK ON dw.DimCustomer (CustomerID, IsCurrent);
GO

/* SCD Type 1 */
IF OBJECT_ID('dw.DimProduct') IS NULL
CREATE TABLE dw.DimProduct (
    ProductKey          INT IDENTITY(1,1) PRIMARY KEY,
    ProductID           INT            NOT NULL UNIQUE,
    ProductName         NVARCHAR(50)   NOT NULL,
    ProductNumber       NVARCHAR(25)   NOT NULL,
    Color               NVARCHAR(15)   NULL,
    CategoryName        NVARCHAR(50)   NULL,
    ParentCategoryName  NVARCHAR(50)   NULL,
    StandardCost        DECIMAL(19,4)  NOT NULL,
    ListPrice           DECIMAL(19,4)  NOT NULL,
    IsActive            BIT            NOT NULL,
    UpdatedAt           DATETIME2(3)   NOT NULL
);
GO

/* Fact – one row per order line, loaded incrementally */
IF OBJECT_ID('dw.FactSalesLine') IS NULL
CREATE TABLE dw.FactSalesLine (
    SalesOrderID        INT            NOT NULL,
    SalesOrderDetailID  INT            NOT NULL,
    OrderDateKey        INT            NOT NULL,
    CustomerKey         INT            NOT NULL,
    ProductKey          INT            NOT NULL,
    OrderQty            SMALLINT       NOT NULL,
    UnitPrice           DECIMAL(19,4)  NOT NULL,
    UnitPriceDiscount   DECIMAL(19,4)  NOT NULL,
    LineTotal           DECIMAL(38,6)  NOT NULL,
    SourceModifiedDate  DATETIME2(3)   NOT NULL,
    LoadedAt            DATETIME2(3)   NOT NULL,
    CONSTRAINT PK_FactSalesLine PRIMARY KEY (SalesOrderID, SalesOrderDetailID)
);
GO

/* Aggregate – fully rebuilt each run */
IF OBJECT_ID('dw.AggSalesMonthly') IS NULL
CREATE TABLE dw.AggSalesMonthly (
    YearMonth          INT            NOT NULL,     -- yyyymm
    ParentCategoryName NVARCHAR(50)   NOT NULL,
    CountryRegion      NVARCHAR(50)   NOT NULL,
    OrderCount         INT            NOT NULL,
    Quantity           INT            NOT NULL,
    Revenue            DECIMAL(38,6)  NOT NULL,
    CONSTRAINT PK_AggSalesMonthly PRIMARY KEY (YearMonth, ParentCategoryName, CountryRegion)
);
GO
