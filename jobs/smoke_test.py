"""
Проверка кластера GitHub Pulse: Spark + HDFS + Iceberg вместе.

Запуск (из папки infra):
    docker compose exec spark-master spark-submit /workspace/jobs/smoke_test.py

Если в конце написано "CLUSTER IS READY" — шаг 2 плана выполнен.
"""
import time

from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("github-pulse-smoke-test").getOrCreate()
sc = spark.sparkContext
spark.sparkContext.setLogLevel("WARN")


def step(n, text):
    print(f"[{n}/5] {text}", flush=True)


# 1. Воркеры подключились к мастеру (даём им до 30 секунд на регистрацию)
for _ in range(30):
    executors = sc._jsc.sc().getExecutorMemoryStatus().size() - 1  # минус сам драйвер
    if executors >= 2:
        break
    time.sleep(1)
step(1, f"Spark {spark.version}, master {sc.master}, executors: {executors}")
assert executors >= 2, "Ожидали 2 воркера — проверь http://localhost:8080"

# 2. Распределённый расчёт: 10 млн строк, 8 партиций, группировка с shuffle
t0 = time.time()
df = spark.range(0, 10_000_000, numPartitions=8).withColumn("bucket", F.col("id") % 10)
counts = df.groupBy("bucket").count().orderBy("bucket").collect()
assert sum(r["count"] for r in counts) == 10_000_000
step(2, f"Spark: 10M rows aggregated on executors in {time.time() - t0:.1f}s")

# 3. HDFS: запись и чтение
path = "hdfs://namenode:9000/tmp/smoke/parquet"
spark.createDataFrame(counts).write.mode("overwrite").parquet(path)
assert spark.read.parquet(path).count() == 10
step(3, f"HDFS: write + read OK ({path})")

# 4. Iceberg: таблица, два снапшота, time travel
spark.sql("CREATE NAMESPACE IF NOT EXISTS gh")
spark.sql("DROP TABLE IF EXISTS gh.smoke PURGE")
spark.sql("CREATE TABLE gh.smoke (id BIGINT, bucket BIGINT) USING iceberg")
df.limit(1000).writeTo("gh.smoke").append()
df.limit(500).writeTo("gh.smoke").append()

snaps = spark.sql("SELECT snapshot_id FROM gh.smoke.snapshots ORDER BY committed_at").collect()
first_snapshot = snaps[0]["snapshot_id"]
rows_then = spark.sql(f"SELECT count(*) AS c FROM gh.smoke VERSION AS OF {first_snapshot}").first()["c"]
rows_now = spark.table("gh.smoke").count()
assert len(snaps) == 2 and rows_then == 1000 and rows_now == 1500
step(4, f"Iceberg: {len(snaps)} snapshots, time travel {rows_then} -> {rows_now} rows OK")

# 5. Уборка
spark.sql("DROP TABLE gh.smoke PURGE")
spark._jvm.org.apache.hadoop.fs.FileSystem.get(sc._jsc.hadoopConfiguration()).delete(
    spark._jvm.org.apache.hadoop.fs.Path("/tmp/smoke"), True
)
step(5, "Cleanup OK")

print("\nCLUSTER IS READY: HDFS + Spark + Iceberg work together\n", flush=True)
spark.stop()
