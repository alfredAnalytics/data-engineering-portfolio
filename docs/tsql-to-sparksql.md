
# T-SQL → Spark SQL Cheat Sheet

Quick reference for moving from SQL Server (T-SQL) to Spark SQL on Databricks. Most SQL works the same; these are the differences.

## ⚠️ Traps: these run without an error but give the wrong answer

| What | T-SQL | Spark SQL | Why it's a trap |
|---|---|---|---|
| Days between two dates | `DATEDIFF(day, start, end)` | `datediff(end, start)` | **The order is reversed.** Copying the T-SQL order gives a negative number. |
| Replace NULL | `ISNULL(col, 0)` | `coalesce(col, 0)` | In Spark, `isnull(col)` exists but means "is this NULL?" and returns true/false. |
| Join text together | `'a' + 'b'` | `concat('a', 'b')` or `'a' \|\| 'b'` | In Spark, `+` tries to add the values as numbers, and text becomes NULL. |

## Everyday differences

| What | T-SQL | Spark SQL |
|---|---|---|
| First N rows | `SELECT TOP 10 ...` | `SELECT ... LIMIT 10` (at the end) |
| Current date and time | `GETDATE()` | `current_timestamp()` |
| Today's date | `CAST(GETDATE() AS DATE)` | `current_date()` |
| Add days | `DATEADD(day, 7, d)` | `date_add(d, 7)` |
| Add months | `DATEADD(month, 1, d)` | `add_months(d, 1)` |
| Format a date | `CONVERT(VARCHAR, d, 23)` / `FORMAT(d, 'yyyy-MM-dd')` | `date_format(d, 'yyyy-MM-dd')` |
| Text length | `LEN(s)` | `length(s)` |
| Find text in text | `CHARINDEX('x', s)` | `instr(s, 'x')` |
| If / else in one line | `IIF(cond, a, b)` | `CASE WHEN cond THEN a ELSE b END` or `if(cond, a, b)` |
| Column names with spaces | `[my column]` | `` `my column` `` (backticks) |
| Temp table | `SELECT ... INTO #temp` | `CREATE OR REPLACE TEMP VIEW temp AS SELECT ...` |
| Create a table from a query | `SELECT ... INTO new_table FROM ...` | `CREATE TABLE new_table AS SELECT ...` |
| List of values in a group | `STRING_AGG(x, ',')` | `concat_ws(',', collect_list(x))` |
| Date spine | recursive CTE + `OPTION (MAXRECURSION 0)` | `explode(sequence(start, end, INTERVAL 1 DAY))` |

## Things that work the same

- `SELECT`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `JOIN`s
- CTEs (`WITH ... AS`)
- Window functions: `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`, `SUM() OVER (...)`, frame clauses
- `CASE WHEN`
- `COALESCE`
- `MERGE INTO` (on Delta tables), with `WHEN MATCHED`, `WHEN NOT MATCHED` and `WHEN NOT MATCHED BY SOURCE`

## Nice extras in Databricks SQL

**`QUALIFY`: filter on a window function without a CTE.** The "latest row per key" pattern in one query:

```sql
-- T-SQL: needs a CTE
WITH ranked AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY unit_id ORDER BY updated_at DESC, load_id DESC) AS rn
    FROM unit_updates
)
SELECT * FROM ranked WHERE rn = 1;

-- Databricks SQL: QUALIFY
SELECT *
FROM unit_updates
QUALIFY ROW_NUMBER() OVER (PARTITION BY unit_id ORDER BY updated_at DESC, load_id DESC) = 1;
```

**`MERGE` shortcuts on Delta tables:** `UPDATE SET *` and `INSERT *` copy every column with the same name, instead of listing them one by one.

```sql
MERGE INTO dim_unit AS tgt
USING stg_unit AS src
ON tgt.unit_id = src.unit_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

**Three-part table names:** Databricks uses `catalog.schema.table` (Unity Catalog), like `main.bronze.permits`, where SQL Server uses `database.schema.table`.
