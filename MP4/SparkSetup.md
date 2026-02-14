# Spark Standalone Cluster Setup (10 CS425 VMs, PySpark)

This document summarizes how we set up Spark 4.0.1 in standalone mode across 10 course VMs and verified it with a small PySpark job.

---

## 1. Install Spark on Each VM

Do this **on all 10 VMs** under a common directory (e.g., `/opt/gxx`).

```bash
cd /opt/gxx

# Download Spark 4.0.1 pre-built for Hadoop 3
wget https://archive.apache.org/dist/spark/spark-4.0.1/spark-4.0.1-bin-hadoop3.tgz

# Extract and rename
tar -xzf spark-4.0.1-bin-hadoop3.tgz
mv spark-4.0.1-bin-hadoop3 spark

# Verify
ls /opt/gxx
# You should see: spark/  spark-4.0.1-bin-hadoop3.tgz  ...
```

> Note: Repeat these steps on *every* VM, so each has its own `/opt/gxx/spark` directory.

---

## 2. Set Environment Variables (per shell / session)

On **each VM**, run:

```bash
export SPARK_HOME="/opt/gxx/spark"
export PATH="$SPARK_HOME/bin:$PATH"
export PYSPARK_PYTHON=python3
```

You can add these lines to `~/.bashrc` (or equivalent) if you want them to persist.
- I have already added them so they should be fine

---

## 3. Start the Spark Master (on one VM)

Pick one VM as the **master**, e.g. `fa25-cs425-8801`. On that VM:

```bash
hostname -f
# Suppose this prints:
# fa25-cs425-8801.cs.illinois.edu

cd /opt/gxx/spark
$SPARK_HOME/sbin/start-master.sh -h fa25-cs425-8801.cs.illinois.edu -p 7077
```

This starts the Spark master at:

```text
spark://fa25-cs425-8801.cs.illinois.edu:7077
```

You can check logs on the master:

```bash
ls $SPARK_HOME/logs
cat $SPARK_HOME/logs/spark-*-org.apache.spark.deploy.master.Master-*.out
```

---

## 4. Start Spark Workers (on the other 9 VMs)

On **each worker VM** (all VMs except the master), set the same env vars, then:

```bash
export SPARK_HOME="/opt/gxx/spark"
export PATH="$SPARK_HOME/bin:$PATH"

MASTER_URL="spark://fa25-cs425-8801.cs.illinois.edu:7077"
$SPARK_HOME/sbin/start-worker.sh "$MASTER_URL"
```

Check worker logs on each worker VM:

```bash
ls $SPARK_HOME/logs
cat $SPARK_HOME/logs/spark-*-org.apache.spark.deploy.worker.Worker-*.out
```

On the **master VM**, you can also verify workers have registered via the master log:

```bash
grep -h "Successfully registered with master" $SPARK_HOME/logs/*worker*.out 2>/dev/null || echo "(no worker logs here; check worker VMs)"
```

Or open the Spark Web UI on port `4040` or the standalone master UI (default port `8080` if enabled) using SSH port forwarding if needed.

---

## 5. Test the Cluster with a Simple PySpark Job

On the **master VM**, create a test directory and script, e.g. `/opt/gxx/spark_test/spark_test.py`:

```bash
mkdir -p /opt/gxx/spark_test
cd /opt/gxx/spark_test

cat > spark_test.py << 'EOF'
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("MP4Sanity").getOrCreate()
sc = spark.sparkContext

# Simple distributed job
rdd = sc.parallelize(range(1_000_000), 10)
result = rdd.count()

print("Result count:", result)

spark.stop()
EOF
```

Set the master URL and run:

```bash
export SPARK_HOME="/opt/gxx/spark"
export PATH="$SPARK_HOME/bin:$PATH"
export PYSPARK_PYTHON=python3

MASTER_URL="spark://fa25-cs425-8801.cs.illinois.edu:7077"

spark-submit --master "$MASTER_URL" spark_test.py
```

You should see logs showing executors starting on multiple worker VMs and output similar to:

```text
Job 0 finished: count at /opt/gxx/spark_test/spark_test.py:7, took XXXX ms
Result count: 1000000
```

This confirms the cluster is working and that the job is running across the worker VMs.

---

## 6. Next Steps for MP4

* Copy your MP4 dataset(s) to a consistent location on each VM or use a shared storage method.
* Implement your two PySpark jobs that mirror the RainStorm applications (Filter+Count, Filter+Transform).
* Run them with `spark-submit --master "$MASTER_URL" ...` and record throughput (tuples/sec) and runtime to compare against your RainStorm implementation.
