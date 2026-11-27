/* =====================================================================
   SCD Type 2 load for a unit dimension (SQL Server / T-SQL)
   ---------------------------------------------------------------------
   What it does:
     - Reads one day of data from a staging table
     - Removes exact duplicates
     - Closes the current row for any unit that changed
     - Inserts a new current row for changed units and brand new units

   Sample data is made up for practice.
   ===================================================================== */


/* ---------------------------------------------------------------------
   1. SETUP: tables and sample data
   --------------------------------------------------------------------- */

DROP TABLE IF EXISTS dbo.dim_unit_scd2;
DROP TABLE IF EXISTS dbo.stg_unit_daily;

CREATE TABLE dbo.dim_unit_scd2 (
    unit_key       INT IDENTITY(1,1) PRIMARY KEY,  -- one key per version of a unit
    unit_id        INT           NOT NULL,         -- business key from the source
    unit_type      VARCHAR(10),
    market_rent    DECIMAL(10,2),
    effective_from DATE          NOT NULL,         -- date this version became true
    effective_to   DATE          NOT NULL,         -- date it stopped (9999-12-31 = still true)
    is_current     BIT           NOT NULL          -- 1 = today's version, 0 = history
);

CREATE TABLE dbo.stg_unit_daily (
    unit_id     INT,
    unit_type   VARCHAR(10),
    market_rent DECIMAL(10,2),
    load_date   DATE
);

INSERT INTO dbo.stg_unit_daily VALUES
-- Day 1: two brand new units
(101,'1BR',1500,'2026-12-01'),
(102,'1BR',1450,'2026-12-01'),
-- Day 2: 101 same, 102 rent up, 201 new
(101,'1BR',1500,'2026-12-02'),
(102,'1BR',1500,'2026-12-02'),
(201,'2BR',1250,'2026-12-02'),
-- Day 3: 101 sent twice (duplicate), 102 same, 201 rent up
(101,'1BR',1500,'2026-12-03'),
(101,'1BR',1500,'2026-12-03'),
(102,'1BR',1500,'2026-12-03'),
(201,'2BR',1300,'2026-12-03');
GO


/* ---------------------------------------------------------------------
   2. LOAD PROCEDURE
   --------------------------------------------------------------------- */

CREATE OR ALTER PROCEDURE dbo.load_dim_unit_scd2
    @load_date DATE
AS
BEGIN
    SET NOCOUNT ON;

    BEGIN TRY
        BEGIN TRANSACTION;

        -- Step 0: get today's clean data (one day only, no exact duplicates)
        DROP TABLE IF EXISTS #src;

        SELECT DISTINCT unit_id, unit_type, market_rent
        INTO   #src
        FROM   dbo.stg_unit_daily
        WHERE  load_date = @load_date;

        -- Step 1: close the current row for units that changed
        UPDATE d
        SET    d.effective_to = @load_date,
               d.is_current   = 0
        FROM   dbo.dim_unit_scd2 AS d
        JOIN   #src AS s ON s.unit_id = d.unit_id
        WHERE  d.is_current = 1
          AND  (s.unit_type <> d.unit_type OR s.market_rent <> d.market_rent);

        -- Step 2: insert a new current row for any unit with no current row
        --         (covers both changed units and brand new units)
        INSERT INTO dbo.dim_unit_scd2
               (unit_id, unit_type, market_rent, effective_from, effective_to, is_current)
        SELECT s.unit_id, s.unit_type, s.market_rent, @load_date, '9999-12-31', 1
        FROM   #src AS s
        LEFT JOIN dbo.dim_unit_scd2 AS d
               ON d.unit_id = s.unit_id
              AND d.is_current = 1
        WHERE  d.unit_id IS NULL;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        -- If anything fails, undo everything from this run
        IF @@TRANCOUNT > 0
            ROLLBACK TRANSACTION;

        THROW;  -- pass the original error back to the caller
    END CATCH
END;
GO


/* ---------------------------------------------------------------------
   3. RUN: load each day in date order
   --------------------------------------------------------------------- */

EXEC dbo.load_dim_unit_scd2 @load_date = '2026-12-01';
EXEC dbo.load_dim_unit_scd2 @load_date = '2026-12-02';
EXEC dbo.load_dim_unit_scd2 @load_date = '2026-12-03';

-- Re-run day 3 to prove the load is safe to repeat (nothing should change)
EXEC dbo.load_dim_unit_scd2 @load_date = '2026-12-03';
GO


/* ---------------------------------------------------------------------
   4. CHECKS
   --------------------------------------------------------------------- */

-- 4a. Full history (expect 5 rows)
SELECT unit_key, unit_id, unit_type, market_rent,
       effective_from, effective_to, is_current
FROM   dbo.dim_unit_scd2
ORDER BY unit_id, effective_from;

-- 4b. Each unit must have exactly one current row (expect no rows)
SELECT unit_id, COUNT(*) AS current_rows
FROM   dbo.dim_unit_scd2
WHERE  is_current = 1
GROUP BY unit_id
HAVING COUNT(*) <> 1;

-- 4c. No gaps or overlaps: each row's end date must equal the next row's start date (expect no rows)
WITH ordered AS (
    SELECT unit_id, effective_from, effective_to,
           LEAD(effective_from) OVER (PARTITION BY unit_id ORDER BY effective_from) AS next_from
    FROM   dbo.dim_unit_scd2
)
SELECT *
FROM   ordered
WHERE  next_from IS NOT NULL
  AND  effective_to <> next_from;

-- 4d. Point-in-time lookup: what was each unit's rent on 2026-12-02?
SELECT unit_id, market_rent
FROM   dbo.dim_unit_scd2
WHERE  effective_from <= '2026-12-02'
  AND  effective_to   >  '2026-12-02'
ORDER BY unit_id;
