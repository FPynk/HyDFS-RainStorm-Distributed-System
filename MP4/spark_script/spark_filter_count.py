#!/usr/bin/env python3
"""
Spark Application 1: Filter & Count

Usage (example):
  spark-submit --master <master-url> spark_script/spark_filter_count.py \
    --input datasets/dataset1.csv \
    --pattern A \
    --column 5 \
    --parallelism 3 \
    --output /tmp/filter_count_out

// app 1 for d1
for p in 2 4 8; do
  spark-submit --master "$MASTER_URL" ./spark_script/spark_filter_count.py \
    --input datasets/dataset1.csv \
    --pattern A \
    --column 5 \
    --parallelism "$p" \
    --output /tmp/spark_app1_out_p${p} \
    >> ./spark_runs/spark_app1_metrics.log
done

// app 1 for d2
for p in 2 4 8; do
  spark-submit --master "$MASTER_URL" ./spark_script/spark_filter_count.py \
    --input datasets/dataset2.csv \
    --pattern A \
    --column 5 \
    --parallelism "$p" \
    --output /tmp/spark_app1_out_p${p} \
    >> ./spark_runs/spark_app1_d2_metrics.log
done

Behavior:
  - Reads a CSV (no header) as all strings.
  - Filters rows where ANY column contains the given pattern (case-sensitive).
  - Groups by the specified column (1-based index) and counts occurrences.
  - Prints rows_out, duration_sec, and throughput_tuples_per_sec.
  - Optionally writes the aggregated result to --output (coalesced to 1 file).
"""

import argparse
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Spark Filter & Count (App 1)")
    parser.add_argument("--input", required=True, help="Path to input CSV file")
    parser.add_argument(
        "--pattern", required=True, help="Substring to filter for (case-sensitive)"
    )
    parser.add_argument(
        "--column",
        type=int,
        required=True,
        help="1-based column index to group by",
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
        help="Optional output directory to write aggregated counts",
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
        SparkSession.builder.appName("MP4-App1-FilterCount")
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

    zero_based = args.column - 1
    key_col = filtered.columns[zero_based]
    grouped = filtered.groupBy(key_col).count()

    start = time.time()
    rows_out = grouped.count()  # force execution
    duration = time.time() - start

    print(f"rows_out: {rows_out}")
    print(f"duration_sec: {duration:.6f}")
    if duration > 0:
        print(f"throughput_tuples_per_sec: {rows_out / duration:.6f}")

    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        grouped.coalesce(1).write.mode("overwrite").csv(str(out_path))

    overall_duration = time.time() - overall_start
    print(f"overall_duration_sec: {overall_duration:.6f}")

    print(
        f"METRICS app=App1 input={args.input} pattern={args.pattern} "
        f"column={args.column} parallelism={args.parallelism or 'default'} "
        f"rows_out={rows_out} duration_sec={duration:.6f} "
        f"throughput={rows_out / duration:.6f}"
    )

    spark.stop()


if __name__ == "__main__":
    main()
