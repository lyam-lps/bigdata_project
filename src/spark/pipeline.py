"""Spark pipeline: raw (wide CSV) -> silver (clean daily series per country) -> gold (one row per country).

Question: for each country, when was the strongest COVID-19 wave (peak of the 7-day average of
new cases per 100,000 inhabitants), how high was it, and what was the apparent case fatality
rate when JHU stopped publishing (2023-03-09)?

On Onyxia, run it through src/spark/run_pipeline.sh. For a quick test on a laptop:
    python src/spark/pipeline.py --raw ./data/raw --out ./data/out
"""

import argparse
import json
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

ID_COLS = ["province", "country", "lat", "long"]
# Below 1M inhabitants a few hundred cases already make a huge rate per 100k,
# so these countries stay in the gold table but are left out of the ranking.
SMALL_POPULATION = 1_000_000
# North Korea reports 1 case and 6 deaths: a fatality rate on so few cases means nothing.
MIN_CASES_FOR_CFR = 1_000


def build_spark(raw_path: str) -> SparkSession:
    builder = SparkSession.builder.appName("bigdata-project-covid-waves")
    if raw_path.startswith("s3a://"):
        # Same S3A settings as in the Spark lab. Onyxia gives temporary credentials,
        # hence the session token and the TemporaryAWSCredentialsProvider.
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    builder = (
        # 200 shuffle partitions (the default) would mean hundreds of tiny tasks for 3 MB of data
        builder.config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        # Spark 4 turns ANSI mode on: one bad value would crash the whole job.
        # We'd rather get a null and count it in the quality report.
        .config("spark.sql.ansi.enabled", "false")
    )
    return builder.getOrCreate()


def read_wide_series(spark, path: str, metric: str):
    """Reads a JHU file (1 row per province, 1 column per day) and returns it in long format."""
    # Everything is read as text and typed afterwards, so that bad values can be counted
    wide = spark.read.csv(path, header=True, inferSchema=False)
    old = wide.columns
    wide = wide.toDF(*(ID_COLS + old[4:]))  # "Province/State" is not a friendly column name
    date_cols = old[4:]
    # 1,143 date columns become 2 columns (date, value): 289 rows -> 330,327 rows
    long = wide.unpivot(ID_COLS, date_cols, "date_raw", "value_raw")
    return (
        # "" instead of null, otherwise the joins on (province, country) would lose the rows
        long.withColumn("province", F.coalesce(F.col("province"), F.lit("")))
        .withColumn("date", F.to_date("date_raw", "M/d/yy"))  # dates look like 1/22/20
        .withColumn(metric, F.col("value_raw").cast(T.LongType()))
        .select("province", "country", "lat", "long", "date", "value_raw", metric)
    ), wide.count(), len(old)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--raw", required=True, help="folder with the 3 raw CSV files")
    p.add_argument("--out", required=True, help="base folder for silver/, gold/ and reports/")
    args = p.parse_args()

    t0 = time.perf_counter()
    timings = {}
    spark = build_spark(args.raw)
    spark.sparkContext.setLogLevel("WARN")
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    print(f"[pipeline] run_id={run_id} master={spark.sparkContext.master} "
          f"namespace={os.environ.get('KUBERNETES_NAMESPACE', 'local')}")

    # ---------------------------------------------------------------- 1. read and type the raw files
    cases, cases_rows, cases_cols = read_wide_series(
        spark, f"{args.raw}/time_series_covid19_confirmed_global.csv", "cum_cases")
    deaths, deaths_rows, deaths_cols = read_wide_series(
        spark, f"{args.raw}/time_series_covid19_deaths_global.csv", "cum_deaths")
    lookup = (
        spark.read.csv(f"{args.raw}/UID_ISO_FIPS_LookUp_Table.csv", header=True, inferSchema=False)
        # Admin2 is filled only for US counties, which we don't need
        .filter(F.col("Admin2").isNull())
        .select(
            F.coalesce("Province_State", F.lit("")).alias("province"),
            F.col("Country_Region").alias("country"),
            "iso3",
            F.col("Population").cast(T.LongType()).alias("population"),
        )
    )

    # Every quality figure of the report is computed here, at each run, and saved with the outputs
    quality = {
        "raw_confirmed_rows": cases_rows, "raw_confirmed_columns": cases_cols,
        "raw_deaths_rows": deaths_rows, "raw_deaths_columns": deaths_cols,
    }

    cases = cases.cache()  # read several times below, no need to parse the CSV again each time
    quality["long_cells_confirmed"] = cases.count()
    quality["unparseable_values"] = cases.filter(F.col("cum_cases").isNull() & F.col("value_raw").isNotNull()).count()
    quality["null_values"] = cases.filter(F.col("value_raw").isNull()).count()
    quality["unparseable_dates"] = cases.filter(F.col("date").isNull()).count()
    dr = cases.agg(F.min("date"), F.max("date"), F.countDistinct("date")).first()
    quality["date_min"], quality["date_max"], quality["n_days"] = str(dr[0]), str(dr[1]), dr[2]
    series = cases.select("province", "country", "lat", "long").distinct()
    quality["n_series"] = series.count()
    quality["series_missing_coordinates"] = series.filter(F.col("lat").isNull() | F.col("long").isNull()).count()
    quality["duplicate_series_keys"] = quality["n_series"] - series.select("province", "country").distinct().count()

    # ---------------------------------------------------------------- 2. join cases, deaths and population
    # Full join: a row present in only one of the two files would show up with a null
    daily = cases.drop("value_raw").join(
        deaths.select("province", "country", "date", "cum_deaths"), ["province", "country", "date"], "full")
    quality["rows_only_in_one_file"] = daily.filter(
        F.col("cum_cases").isNull() | F.col("cum_deaths").isNull()).count()
    quality["rows_deaths_greater_than_cases"] = daily.filter(F.col("cum_deaths") > F.col("cum_cases")).count()

    daily = daily.join(lookup, ["province", "country"], "left")
    # Cruise ships, Olympic Games, Antarctica, "Unknown", "Repatriated Travellers": they have no
    # population, so no rate per 100k. They go to quarantine instead of being silently dropped.
    keyed = daily.withColumn(
        "quarantine_reason",
        F.when(F.col("iso3").isNull() & F.col("population").isNull(), F.lit("no_lookup_match_no_population"))
        .when(F.col("population").isNull() | (F.col("population") <= 0), F.lit("no_population")),
    ).cache()
    quarantine = keyed.filter(F.col("quarantine_reason").isNotNull())
    kept = keyed.filter(F.col("quarantine_reason").isNull())
    q_series = quarantine.select("province", "country", "quarantine_reason").distinct()
    quality["quarantined_series"] = [
        {"province": r.province, "country": r.country, "reason": r.quarantine_reason}
        for r in q_series.orderBy("country", "province").collect()
    ]
    quality["quarantined_rows"] = quarantine.count()

    # ---------------------------------------------------------------- 3. provinces -> one series per country
    # France = metropolitan France + 11 overseas territories, China = 34 provinces, etc.
    country_pop = kept.select("province", "country", "population").distinct().groupBy("country").agg(
        F.sum("population").alias("population"), F.count("*").alias("n_provinces"))
    iso = lookup.filter(F.col("province") == "").select("country", "iso3")
    by_country = (
        kept.groupBy("country", "date")
        .agg(F.sum("cum_cases").alias("cum_cases"), F.sum("cum_deaths").alias("cum_deaths"))
        .join(country_pop, "country").join(iso, "country", "left")
    )

    w = Window.partitionBy("country").orderBy("date")
    w7 = w.rowsBetween(-6, 0)  # the day itself and the 6 days before
    silver = (
        by_country
        # The files are cumulative: new cases of the day = today's total - yesterday's total
        .withColumn("new_cases_raw", F.col("cum_cases") - F.lag("cum_cases", 1, 0).over(w))
        .withColumn("new_deaths_raw", F.col("cum_deaths") - F.lag("cum_deaths", 1, 0).over(w))
        # A negative value is a country correcting its own total afterwards (France: -348,840 on
        # 2021-05-20). We keep a flag, then count the day as 0 so it can't hide a real wave.
        .withColumn("is_case_correction", F.col("new_cases_raw") < 0)
        .withColumn("is_death_correction", F.col("new_deaths_raw") < 0)
        .withColumn("new_cases", F.greatest("new_cases_raw", F.lit(0)))
        .withColumn("new_deaths", F.greatest("new_deaths_raw", F.lit(0)))
        # No 7-day average before the 7th day, otherwise the first days would be averaged on fewer days
        .withColumn("rn", F.row_number().over(w))
        .withColumn("new_cases_7d", F.when(F.col("rn") >= 7, F.avg("new_cases").over(w7)))
        .withColumn("new_cases_7d_raw", F.when(F.col("rn") >= 7, F.avg("new_cases_raw").over(w7)))
        .withColumn("new_cases_7d_per_100k", F.col("new_cases_7d") * 100000 / F.col("population"))
        .drop("rn")
    ).cache()

    quality["silver_rows"] = silver.count()
    quality["n_countries"] = silver.select("country").distinct().count()
    quality["country_days_with_case_correction"] = silver.filter("is_case_correction").count()
    quality["countries_with_case_correction"] = silver.filter("is_case_correction").select("country").distinct().count()
    quality["country_days_with_death_correction"] = silver.filter("is_death_correction").count()
    # Weekends, weekly reporting, countries that stopped publishing: the total doesn't move
    quality["country_days_zero_new_cases"] = silver.filter(F.col("new_cases_raw") == 0).count()
    biggest = silver.orderBy("new_cases_raw").select("country", "date", "new_cases_raw").first()
    quality["largest_case_correction"] = {"country": biggest.country, "date": str(biggest.date),
                                          "value": biggest.new_cases_raw}

    # ---------------------------------------------------------------- 4. gold: one row per country
    # Peak = highest 7-day average per 100k. If two days tie, we keep the first one.
    wp = Window.partitionBy("country").orderBy(F.col("new_cases_7d_per_100k").desc_nulls_last(), "date")
    # Same thing without the cleaning, only to measure how much the cleaning changes the answer
    wn = Window.partitionBy("country").orderBy(F.col("new_cases_7d_raw").desc_nulls_last(), "date")
    peak = (silver.withColumn("r", F.row_number().over(wp)).filter("r = 1")
            .select("country", F.col("date").alias("peak_date"),
                    F.round("new_cases_7d", 2).alias("peak_new_cases_7d"),
                    F.round("new_cases_7d_per_100k", 4).alias("peak_per_100k")))
    naive = (silver.withColumn("r", F.row_number().over(wn)).filter("r = 1")
             .select("country", F.col("date").alias("naive_peak_date")))
    totals = silver.groupBy("country", "iso3", "population", "n_provinces").agg(
        # totals = value on the last day of the series
        F.max_by("cum_cases", "date").alias("total_cases"),
        F.max_by("cum_deaths", "date").alias("total_deaths"),
        F.min(F.when(F.col("cum_cases") > 0, F.col("date"))).alias("first_case_date"),
        F.sum(F.col("is_case_correction").cast("int")).alias("n_case_corrections"),
        F.sum(F.when(F.col("new_cases_raw") < 0, F.col("new_cases_raw")).otherwise(0)).alias("case_correction_volume"),
    )
    gold = (
        totals.join(peak, "country").join(naive, "country")
        .withColumn("cfr_pct", F.when(F.col("total_cases") >= MIN_CASES_FOR_CFR,
                                      F.round(F.col("total_deaths") * 100 / F.col("total_cases"), 3)))
        .withColumn("small_population", F.col("population") < SMALL_POPULATION)
        .withColumn("peak_changed_by_cleaning", F.col("peak_date") != F.col("naive_peak_date"))
    )
    rank_w = Window.orderBy(F.col("peak_per_100k").desc())  # one partition, fine for 196 rows
    ranked = gold.filter(~F.col("small_population")).withColumn("rank_peak_per_100k", F.row_number().over(rank_w))
    gold = gold.join(ranked.select("country", "rank_peak_per_100k"), "country", "left").orderBy("country").cache()
    quality["gold_rows"] = gold.count()
    quality["countries_peak_changed_by_cleaning"] = gold.filter("peak_changed_by_cleaning").count()
    timings["transform_s"] = round(time.perf_counter() - t0, 2)

    # ---------------------------------------------------------------- 5. write to S3
    t = time.perf_counter()
    # One file per dataset: splitting a few MB into many files would only create small files on S3
    silver.coalesce(1).write.mode("overwrite").parquet(f"{args.out}/silver/covid_daily_country")
    quarantine.drop("value_raw").coalesce(1).write.mode("overwrite").parquet(f"{args.out}/silver/quarantine")
    gold.coalesce(1).write.mode("overwrite").parquet(f"{args.out}/gold/country_waves")
    # A CSV copy of gold, easy to open without Spark or DuckDB
    gold.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{args.out}/gold/country_waves_csv")
    timings["write_s"] = round(time.perf_counter() - t, 2)
    timings["total_s"] = round(time.perf_counter() - t0, 2)

    # Run report (quality figures + timings), kept on S3 next to the data it describes
    report = {"run_id": run_id, "master": spark.sparkContext.master, "spark_version": spark.version,
              "namespace": os.environ.get("KUBERNETES_NAMESPACE", "local"),
              "raw": args.raw, "out": args.out, "quality": quality, "timings": timings}
    spark.createDataFrame([(json.dumps(report, default=str),)], ["value"]).coalesce(1) \
        .write.mode("overwrite").text(f"{args.out}/reports/run_id={run_id}")

    print("[pipeline] REPORT " + json.dumps(report, default=str, indent=1))
    print("[pipeline] top 10 countries (population >= 1M) by peak of new cases / 100k / day (7-day avg):")
    gold.filter(F.col("rank_peak_per_100k").isNotNull()).orderBy("rank_peak_per_100k").select(
        "rank_peak_per_100k", "country", "peak_date", "peak_per_100k", "total_cases", "cfr_pct").show(10, False)
    print("[pipeline] France:")
    gold.filter("country = 'France'").show(truncate=False, vertical=True)
    spark.stop()


if __name__ == "__main__":
    main()
