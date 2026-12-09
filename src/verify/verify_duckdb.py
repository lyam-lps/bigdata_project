"""Independent check of the Spark result with DuckDB.

We start again from the RAW files, with another engine and plain SQL (no code shared with
pipeline.py), and compare the result with the gold table written by Spark, country by country.
If both agree on all 196 countries, a bug in one of them would have to be made identically in
the other, which is unlikely.

On Onyxia, run it through src/verify/run_verify.sh (DuckDB reaches S3 with the
"s3_onyxia_connection" secret that Onyxia creates at startup).
Exit code 0 if every country matches, 1 otherwise.
"""

import argparse
import os
import sys
import time
from datetime import datetime

import duckdb

SQL = """
CREATE OR REPLACE TABLE lookup AS
SELECT coalesce(Province_State, '') AS province, Country_Region AS country, iso3,
       TRY_CAST(Population AS BIGINT) AS population
FROM read_csv('{raw}/UID_ISO_FIPS_LookUp_Table.csv', all_varchar = true)
WHERE Admin2 IS NULL;

-- One row per province, day and value (DuckDB's UNPIVOT, where Spark used DataFrame.unpivot)
CREATE OR REPLACE TABLE cases AS
WITH w AS (SELECT * FROM read_csv('{raw}/time_series_covid19_confirmed_global.csv', all_varchar = true))
SELECT coalesce("Province/State", '') AS province, "Country/Region" AS country,
       strptime(d, '%m/%d/%y')::DATE AS date, TRY_CAST(v AS BIGINT) AS cum_cases
FROM (UNPIVOT w ON COLUMNS(* EXCLUDE ("Province/State", "Country/Region", "Lat", "Long")) INTO NAME d VALUE v);

CREATE OR REPLACE TABLE deaths AS
WITH w AS (SELECT * FROM read_csv('{raw}/time_series_covid19_deaths_global.csv', all_varchar = true))
SELECT coalesce("Province/State", '') AS province, "Country/Region" AS country,
       strptime(d, '%m/%d/%y')::DATE AS date, TRY_CAST(v AS BIGINT) AS cum_deaths
FROM (UNPIVOT w ON COLUMNS(* EXCLUDE ("Province/State", "Country/Region", "Lat", "Long")) INTO NAME d VALUE v);

-- Same rules as the report, written again from scratch: drop the series without population,
-- add up the provinces, count negative daily values as 0, average over 7 days
CREATE OR REPLACE TABLE expected AS
WITH kept AS (
  SELECT c.*, d.cum_deaths, l.population
  FROM cases c JOIN deaths d USING (province, country, date)
  JOIN lookup l USING (province, country)
  WHERE l.population > 0
), pop AS (
  SELECT country, sum(population) AS population FROM (SELECT DISTINCT province, country, population FROM kept)
  GROUP BY country
), ctry AS (
  SELECT country, date, sum(cum_cases) AS cum_cases, sum(cum_deaths) AS cum_deaths
  FROM kept GROUP BY country, date
), daily AS (
  SELECT *, greatest(cum_cases - coalesce(lag(cum_cases) OVER w, 0), 0) AS new_cases,
         row_number() OVER w AS rn
  FROM ctry WINDOW w AS (PARTITION BY country ORDER BY date)
), avg7 AS (
  SELECT d.*, p.population,
         CASE WHEN rn >= 7 THEN avg(new_cases) OVER (PARTITION BY d.country ORDER BY date
                                                     ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) END AS avg7
  FROM daily d JOIN pop p USING (country)
)
SELECT country,
       -- day with the highest rate (on a tie, the earliest day, like Spark)
       arg_max(date, (avg7 * 100000 / population, -epoch(date))) FILTER (WHERE avg7 IS NOT NULL) AS peak_date,
       round(max(avg7 * 100000 / population), 4) AS peak_per_100k,
       arg_max(cum_cases, date) AS total_cases,
       arg_max(cum_deaths, date) AS total_deaths
FROM avg7 GROUP BY country;
"""


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--raw", required=True)
    p.add_argument("--gold", required=True, help="folder of the gold Parquet written by Spark")
    args = p.parse_args()

    print(f"[verify] namespace={os.environ.get('KUBERNETES_NAMESPACE', 'local')} "
          f"date={datetime.now().astimezone():%Y-%m-%d %H:%M:%S %Z} duckdb={duckdb.__version__}")
    con = duckdb.connect()
    t = time.perf_counter()
    for stmt in SQL.format(raw=args.raw).split(";"):
        if stmt.strip():
            con.execute(stmt)
    print(f"[verify] independent recomputation from raw: {time.perf_counter() - t:.2f} s")

    # The Spark result we want to check
    con.execute(f"CREATE TABLE gold AS SELECT * FROM read_parquet('{args.gold}/*.parquet')")
    n_exp = con.execute("SELECT count(*) FROM expected").fetchall()[0][0]
    n_gold = con.execute("SELECT count(*) FROM gold").fetchall()[0][0]
    # Any country missing on one side, or with a different peak or total, counts as a mismatch.
    # Peaks are rounded to 4 decimals on both sides, hence the small tolerance.
    mismatches = con.execute("""
        SELECT coalesce(e.country, g.country) AS country, e.peak_date, g.peak_date AS spark_peak_date,
               e.peak_per_100k, g.peak_per_100k AS spark_peak_per_100k, e.total_cases, g.total_cases AS spark_total
        FROM expected e FULL JOIN gold g USING (country)
        WHERE e.country IS NULL OR g.country IS NULL
           OR e.peak_date <> g.peak_date
           OR abs(e.peak_per_100k - g.peak_per_100k) > 1e-3
           OR e.total_cases <> g.total_cases OR e.total_deaths <> g.total_deaths
    """).fetchall()

    print(f"[verify] countries: duckdb={n_exp} spark={n_gold}")
    # A few countries printed side by side, easy to read on the screenshot
    for c in ("France", "Israel", "US", "China"):
        e = con.execute("SELECT peak_date, peak_per_100k, total_cases, total_deaths FROM expected WHERE country = ?",
                        [c]).fetchall()
        g = con.execute("SELECT peak_date, peak_per_100k, total_cases, total_deaths FROM gold WHERE country = ?",
                        [c]).fetchall()
        print(f"[verify] {c:7s} duckdb={e[0]} spark={g[0]}")
    if mismatches or n_exp != n_gold:
        print(f"[verify] FAILED: {len(mismatches)} mismatching countries")
        for m in mismatches[:20]:
            print("   ", m)
        sys.exit(1)
    print(f"[verify] OK: the {n_gold} countries match (peak date, peak per 100k, total cases, total deaths)")


if __name__ == "__main__":
    main()
