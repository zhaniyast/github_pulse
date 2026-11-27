"""
GitHub Pulse — журнал загрузки в Iceberg (шаг 11 плана).

download.py ведёт журнал data/ingest_log.csv (что загружено, сколько байт и событий, сколько секунд).
Этот скрипт кладёт журнал в таблицу gh.ingest_log и печатает итоги для отчёта: объём, число событий
и скорость загрузки. Повторный запуск перезаписывает таблицу (новый снапшот Iceberg).

Запуск (из папки infra), после загрузки:
    docker compose exec spark-master spark-submit /workspace/ingest/register_log.py
"""
from pyspark.sql import SparkSession, functions as F

LOG = "file:///workspace/data/ingest_log.csv"

spark = SparkSession.builder.appName("github-pulse-ingest-log").master("local[2]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

log = (spark.read.option("header", True).option("inferSchema", True).csv(LOG)
       .withColumn("day", F.to_date("day"))
       .withColumn("finished_at", F.to_timestamp("finished_at")))
spark.sql("CREATE NAMESPACE IF NOT EXISTS gh")
log.writeTo("gh.ingest_log").using("iceberg").createOrReplace()

loaded = spark.table("gh.ingest_log").filter("status = 'loaded'")
s = loaded.agg(F.count("*").alias("files"), F.sum("bytes").alias("bytes"), F.sum("events").alias("events"),
               F.sum("download_s").alias("dl"), F.sum("upload_s").alias("up"),
               F.min("day").alias("first"), F.max("day").alias("last")).first()
print("\n" + "=" * 64)
spark.table("gh.ingest_log").groupBy("status").count().show()
print(f"Loaded files:  {s['files']} ({s['first']} .. {s['last']})")
print(f"Raw size:      {s['bytes'] / 1e9:.2f} GB, {s['events']:,} events")
print(f"Download:      {s['bytes'] / 1e6 / s['dl']:.2f} MB/s per stream")
print(f"HDFS upload:   {s['bytes'] / 1e6 / s['up']:.2f} MB/s per stream")
print("=" * 64)
spark.stop()
