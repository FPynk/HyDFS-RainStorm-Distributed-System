You’re basically done with the “install Spark” part. What you still owe the MP, according to the spec, is:

---

## 1. What the spec actually wants from Spark

From the MP text, you need to:

1. **Run Spark Streaming on the same 10-VM cluster** you used for RainStorm.
2. **Use two datasets** (call them D1 and D2).
3. For **each dataset**, implement **two streaming applications** (each with ≥2 stages).
   So:

   * Dataset 1: App A, App B
   * Dataset 2: App A, App B
     → **4 total experiments**.
4. For each experiment, run it on **both systems**:

   * RainStorm (your MP4 code)
   * Spark Streaming (your PySpark job)
5. Use the **same cluster + dataset + “topology” (#tasks per stage)** on both, as fairly as you can.
6. Measure **performance as output tuples per time**, take **≥3 runs per configuration**, and report:

   * Average
   * Standard deviation
7. Put this in the report with **plots and discussion** (not just numbers).

---

## 2. Reusing your MP4 apps for Spark

RainStorm already needs these two apps for the **demo**:

* **Application 1: Filter & Count** (dataset1.csv)

  * Stage 1: Filter lines containing pattern A.
  * Stage 2: AggregateByKey on column N, counting lines per key.

* **Application 2: Filter & Transform** (dataset2.csv)

  * Stage 1: Filter lines containing pattern B.
  * Stage 2: Transform → output fields 1–3 (CSV).

The easiest way to satisfy the Spark part is:

* Use **these same two apps** as the two streaming applications.
* Use **your two CSVs in `./datasets`** as the two datasets.

That gives you the 4 required experiments:

1. D1 + Filter&Count – RainStorm vs Spark
2. D1 + Filter&Transform – RainStorm vs Spark
3. D2 + Filter&Count – RainStorm vs Spark
4. D2 + Filter&Transform – RainStorm vs Spark

(If the datasets are small and you care about being “100s of MB” per the spec, you can always generate larger versions by concatenating them into bigger files, but that’s more of a spirit-of-the-assignment thing than something they usually police hard.)

---

## 3. What to actually implement on the Spark side

In `/opt/gxx/cs425-g88-mp4`, you already have:

```text
/workspace
  datasets/
    dataset1.csv
    dataset2.csv
```

I’d make a directory for Spark jobs next to your Go code:

```bash
cd /opt/gxx/cs425-g88-mp4
mkdir -p spark_jobs
```

Then add **two PySpark scripts**:

1. `spark_filter_count.py`  (implements Application 1)
2. `spark_filter_transform.py`  (implements Application 2)

At a high level, each script should:

### Common setup

* `SparkSession.builder.appName("MP4-AppX").getOrCreate()`
* Read the CSV from `./datasets` (either as:

  * Structured Streaming: `spark.readStream.schema(...).csv("datasets")`, or
  * Batch but treated as “stream” for timing: `spark.read.csv("datasets/datasetX.csv")`)

For fairness & topology matching:

* Use **the same parallelism** as RainStorm’s tasks per stage:

  * e.g., if RainStorm uses `Ntasks_per_stage = 3`, set `df = df.repartition(3)` or configure `spark.default.parallelism=3`.
* Keep it simple: you don’t need complex micro-batch windows; just process the file(s) and time it.

### App 1: Filter & Count

* Inputs: dataset file, `pattern A`, column index `N`
* Logic (batch-style pseudocode):

```python
df = spark.read.csv("datasets/dataset1.csv", header=False)  # or True if you want
# Filter: pattern A (case-sensitive)
filtered = df.filter(df["_c0"].contains(pattern_A) | df["_c1"].contains(pattern_A) | ...)
# AggregateByKey: group by column N, count
result = filtered.groupBy(df[f"_c{N}"]).count()
# Force execution & measure time
start = time.time()
out = result.count()      # or write to disk
end = time.time()
duration = end - start
print("rows_out:", out)
print("duration_sec:", duration)
print("throughput_tuples_per_sec:", out / duration)
```

### App 2: Filter & Transform

* Inputs: dataset file, `pattern B`
* Logic:

```python
df = spark.read.csv("datasets/dataset2.csv", header=False)
filtered = df.filter( ... contains(pattern_B) ... )
# Select fields 1–3 (0,1,2) and write to a single output
result = filtered.select("_c0", "_c1", "_c2")
start = time.time()
out = result.count()      # or write to disk
end = time.time()
print("rows_out:", out)
print("duration_sec:", duration)
print("throughput_tuples_per_sec:", out / duration)
```

That’s enough: Spark is doing the same **two-stage logical pipeline** (filter + agg / filter + transform) on the same data, on the same cluster.

---

## 4. How to run each experiment

For **each script**, you’ll run:

```bash
cd /opt/gxx/cs425-g88-mp4
MASTER_URL="spark://fa25-cs425-8801.cs.illinois.edu:7077"

spark-submit \
  --master "$MASTER_URL" \
  spark_jobs/spark_filter_count.py \
  --input datasets/dataset1.csv \
  --pattern "YourPatternA" \
  --column 5
```

and similarly for `spark_filter_transform.py` with `--pattern "YourPatternB"`.

### For each of the 4 experiments

* **On RainStorm**:

  * Run your `RainStorm` binary with:

    * `Nstages=2`
    * `Ntasks_per_stage=3`
    * correct `op_exe` / `op_args` for filter + agg or filter + transform
    * `hydfs_src_directory` pointing to dataset1 or dataset2 (wherever you put it in HyDFS)
    * `hydfs_dest_filename` a fresh output file
    * `exactly_once` toggled as desired for the experiment
    * `INPUT_RATE`, `LW`, `HW` as appropriate
  * Measure:

    * total output lines (e.g., `wc -l` on HyDFS output file)
    * total runtime (use your leader log timestamps or `time ./RainStorm ...`)
    * compute throughput = lines / seconds

* **On Spark**:

  * Run `spark-submit` on the corresponding PySpark script.
  * Each script prints:

    * `rows_out`
    * `duration_sec`
    * `throughput_tuples_per_sec = rows_out / duration_sec`

### Repetitions

For each experiment/system combo:

* Do **at least 3 runs** (same parameters).
* Record:

  * `throughput_tuples_per_sec` from each run.
* Compute:

  * mean throughput
  * standard deviation

So your table for **one** experiment looks like:

| System    | Run1 t/s | Run2 t/s | Run3 t/s | Mean t/s | StdDev |
| --------- | -------- | -------- | -------- | -------- | ------ |
| RainStorm | …        | …        | …        | …        | …      |
| Spark     | …        | …        | …        | …        | …      |

Repeat this for the **4 experiments**.

---

## 5. What you need for the report

Per the spec, your report must include (for the Spark section):

1. A **brief description of the two datasets** (you can say they’re the Austin roadway sign datasets or whatever the demo ones are derived from).
2. A **brief description of each of the 4 streaming applications**:

   * D1 + Filter&Count
   * D1 + Filter&Transform
   * D2 + Filter&Count
   * D2 + Filter&Transform
3. **Plots** comparing RainStorm vs Spark:

   * For each dataset, one figure with two plots/bars (App1 & App2 vs RainStorm/Spark), or
   * 4 small plots, one per app/dataset.
4. A short **discussion**:

   * Is RainStorm faster or slower?
   * Do results match your intuition (e.g., Spark better at storage, RainStorm lightweight, etc.)?
   * Any bottlenecks you saw (HyDFS I/O, network, etc.).

---

If you want, next step we can sketch the exact `spark_filter_count.py` and `spark_filter_transform.py` skeletons so you can drop them straight into `spark_jobs/` and start collecting numbers.
