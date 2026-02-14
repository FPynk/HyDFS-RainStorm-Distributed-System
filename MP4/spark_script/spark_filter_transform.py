#!/usr/bin/env python3
"""
Spark Application 2: Filter & Transform

Usage (example):
  spark-submit --master <master-url> spark_script/spark_filter_transform.py \
    --input datasets/dataset2.csv \
    --pattern 2022 \
    --parallelism 3 \
    --output /tmp/filter_transform_out

/ App2 for D1
for p in 2 4 8; do
  spark-submit --master "$MASTER_URL" ./spark_script/spark_filter_transform.py \
    --input datasets/dataset1.csv \
    --pattern 2022 \
    --parallelism 3 \
    --output /tmp/spark_app1_out_p${p} \
    >> ./spark_runs/spark_app2_d1_metrics.log
done

Behavior:
  - Reads a CSV (no header) as all strings.
  - Filters rows where ANY column contains the given pattern (case-sensitive).
  - Selects the first three columns (_c0, _c1, _c2) as the transformed output.
  - Prints rows_out, duration_sec, throughput_tuples_per_sec, and overall_duration_sec.
  - Optionally writes the transformed result to --output (coalesced to 1 file).
"""

import argparse
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Spark Filter & Transform (App 2)")
    parser.add_argument("--input", required=True, help="Path to input CSV file")
    parser.add_argument(
        "--pattern", required=True, help="Substring to filter for (case-sensitive)"
    )
    parser.add_argument(
        "--parallelism",
        type=int,
        default=None,
        help="Optional desired parallelism / shuffle partitions",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Optional output directory to write transformed rows",
    )
    return parser.parse_args()


def build_filter_condition(df, pattern: str):
    """Return a column expression that checks if any column contains the pattern."""
    cols = df.columns
    cond = None
    for c in cols:
        expr = F.col(c).contains(pattern)
        cond = expr if cond is None else (cond | expr)
    return cond if cond is not None else F.lit(False)


def main() -> None:
    args = parse_args()
    overall_start = time.time()
    spark = (
        SparkSession.builder.appName("MP4-App2-FilterTransform")
        .config("spark.sql.shuffle.partitions", args.parallelism or "200")
        .getOrCreate()
    )

    # Read as all strings, no header.
    df = (
        spark.read.option("header", "false")
        .option("inferSchema", "false")
        .csv(args.input)
    )
    if args.parallelism:
        df = df.repartition(args.parallelism)

    filter_cond = build_filter_condition(df, args.pattern)
    filtered = df.filter(filter_cond)

    # Select first three columns (if present).
    cols = filtered.columns[:3]
    result = filtered.select(*cols)

    start = time.time()
    rows_out = result.count()  # force execution
    duration = time.time() - start

    print(f"rows_out: {rows_out}")
    print(f"duration_sec: {duration:.6f}")
    if duration > 0:
        print(f"throughput_tuples_per_sec: {rows_out / duration:.6f}")

    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        result.coalesce(1).write.mode("overwrite").csv(str(out_path))

    overall_duration = time.time() - overall_start
    print(f"overall_duration_sec: {overall_duration:.6f}")

    spark.stop()


if __name__ == "__main__":
    main()
