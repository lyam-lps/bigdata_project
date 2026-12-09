"""Measurement behind the choice of Parquet for silver and gold (report, "alternatives considered").

DuckDB answers the same question twice: total cases per country on the last day.
  A) from the raw CSV: every one of the 1,147 columns has to be read and unpivoted
  B) from the silver Parquet: only the 3 useful columns are read
Each query runs REPEAT times and we keep the median, so that one slow network call doesn't
decide the result.

On Onyxia it is started by src/verify/run_verify.sh.
"""

import argparse
import os
import statistics
import time
from datetime import datetime

import duckdb

REPEAT = 5

Q_CSV = """
WITH w AS (SELECT * FROM read_csv('{base}/raw/time_series_covid19_confirmed_global.csv', all_varchar = true)),
l AS (SELECT "Country/Region" AS country, strptime(d, '%m/%d/%y')::DATE AS date, v::BIGINT AS v
      FROM (UNPIVOT w ON COLUMNS(* EXCLUDE ("Province/State", "Country/Region", "Lat", "Long"))
            INTO NAME d VALUE v))
SELECT country, sum(v) FROM l WHERE date = (SELECT max(date) FROM l) GROUP BY country
"""

Q_PARQUET = """
SELECT country, cum_cases FROM read_parquet('{base}/silver/covid_daily_country/*.parquet')
WHERE date = (SELECT max(date) FROM read_parquet('{base}/silver/covid_daily_country/*.parquet'))
"""


def bench(con, sql):
    """Runs the query REPEAT times, returns (median, min, max, number of rows)."""
    times, n = [], 0
    for _ in range(REPEAT):
        t = time.perf_counter()
        n = len(con.execute(sql).fetchall())
        times.append(time.perf_counter() - t)
    return statistics.median(times), min(times), max(times), n


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--base", required=True)
    args = p.parse_args()
    print(f"[bench] namespace={os.environ.get('KUBERNETES_NAMESPACE', 'local')} "
          f"date={datetime.now().astimezone():%Y-%m-%d %H:%M:%S %Z} repeat={REPEAT}")
    con = duckdb.connect()
    for name, sql in (("raw wide CSV", Q_CSV), ("silver Parquet", Q_PARQUET)):
        med, lo, hi, n = bench(con, sql.format(base=args.base))
        print(f"[bench] {name:15s} median={med:.3f}s min={lo:.3f}s max={hi:.3f}s rows={n}")


if __name__ == "__main__":
    main()
