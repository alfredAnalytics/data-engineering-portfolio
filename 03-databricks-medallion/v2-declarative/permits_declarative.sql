CREATE OR REFRESH STREAMING TABLE bronze_permits
COMMENT "Raw City of Calgary building permits, one row per permit per file, as received"
AS SELECT
  *,
  current_timestamp()  AS _ingested_at,
  _metadata.file_path  AS _source_file
FROM STREAM read_files(
  '/Volumes/workspace/bronze/raw_files/permits_api/',
  format => 'json',
  multiLine => true,
  inferColumnTypes => false
);

CREATE OR REFRESH MATERIALIZED VIEW silver_permits (
  CONSTRAINT permit_id_present   EXPECT (permit_id IS NOT NULL)                                   ON VIOLATION FAIL UPDATE,
  CONSTRAINT issued_after_apply  EXPECT (days_to_issue IS NULL OR days_to_issue >= 0)            ON VIOLATION DROP ROW,
  CONSTRAINT known_status        EXPECT (status_group <> 'Unknown'),
  CONSTRAINT positive_cost       EXPECT (est_project_cost IS NULL OR est_project_cost > 0)
)
COMMENT "Cleaned permits: real types, one row per permit (latest version received)"
AS
WITH typed AS (
  SELECT
    permitnum                                         AS permit_id,
    statuscurrent                                     AS status,
    try_cast(substring(applieddate, 1, 10) AS DATE)   AS applied_date,
    try_cast(substring(issueddate, 1, 10) AS DATE)    AS issued_date,
    workclassgroup                                    AS work_class,
    communityname                                     AS community,
    CAST(try_cast(housingunits AS DOUBLE) AS INT)     AS housing_units,
    try_cast(estprojectcost AS DOUBLE)                AS est_project_cost,
    try_cast(totalsqft AS DOUBLE)                     AS total_sqft,
    _ingested_at,
    _source_file
  FROM bronze_permits
)
SELECT
  permit_id,
  status,
  applied_date,
  issued_date,
  work_class,
  community,
  housing_units,
  est_project_cost,
  total_sqft,
  CASE
    WHEN status = 'Completed'                    THEN 'Done'
    WHEN status IN ('Cancelled', 'Expired')      THEN 'Stopped'
    WHEN status = 'Hold'                         THEN 'On hold'
    WHEN status IN ('Issued Permit', 'Pre Backfill Phase', 'Pre Board Phase',
                    'Final Phase', 'In Review')  THEN 'In progress'
    ELSE 'Unknown'
  END                                            AS status_group,
  datediff(issued_date, applied_date)            AS days_to_issue,
  status = 'In Review'                           AS flag_in_review_after_issue
FROM typed
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY permit_id
  ORDER BY _ingested_at DESC, _source_file DESC
) = 1;

CREATE OR REFRESH MATERIALIZED VIEW gold_permits_monthly
COMMENT "Permits per issue month, work class and status group"
AS SELECT
  trunc(issued_date, 'MM')   AS issued_month,
  work_class,
  status_group,
  COUNT(*)                   AS permit_count,
  SUM(housing_units)         AS housing_units,
  SUM(est_project_cost)      AS total_est_cost,
  COUNT(est_project_cost)    AS permits_with_cost
FROM silver_permits
GROUP BY trunc(issued_date, 'MM'), work_class, status_group;

CREATE OR REFRESH MATERIALIZED VIEW gold_community_new_builds
COMMENT "New building permits by community"
AS SELECT
  community,
  COUNT(*)                                  AS new_build_permits,
  SUM(housing_units)                        AS new_housing_units,
  ROUND(SUM(housing_units) / COUNT(*), 1)   AS units_per_permit,
  ROUND(AVG(est_project_cost), 0)           AS avg_est_cost,
  COUNT(est_project_cost)                   AS permits_with_cost,
  percentile_approx(days_to_issue, 0.5)     AS median_days_to_issue
FROM silver_permits
WHERE work_class = 'New'
GROUP BY community;
