"""
GitHub Pulse — обработка сырых событий в Spark (шаги 8, 9, 12 плана).

Читает часовые файлы из HDFS (/gharchive/raw/date=YYYY-MM-DD/HH.json.gz) и строит две Iceberg-таблицы:

  gh.events     — очищенные события: только нужные типы, без дублей и ботов, логины заменены хешем.
                  Партиции по дням (days(created_at)), повторный запуск перезаписывает только свои дни.
  gh.repo_daily — по одной строке на репозиторий в день: звёзды, форки, PR, issues, пуши,
                  число разных участников. Обновляется через MERGE INTO (функция Iceberg).

Запуск (из папки infra):
    # все загруженные дни
    docker compose exec spark-master spark-submit /workspace/jobs/process_events.py
    # только июль, с подробной статистикой очистки для отчёта
    docker compose exec spark-master spark-submit /workspace/jobs/process_events.py --start 2026-07-01 --end 2026-07-31 --stats

Почему Spark: десятки миллионов JSON-событий не помещаются в память одного процесса pandas;
Spark читает файлы параллельно (одна задача на файл) на двух воркерах и делит группировки между ними.
"""
import argparse
import csv
import os
import time
from datetime import datetime

from pyspark.sql import SparkSession, functions as F

RAW_PATH = "hdfs://namenode:9000/gharchive/raw"
METRICS_PATH = "/workspace/data/metrics/process_runs.csv"

# Только поля, которые нужны проекту. Явная схема = Spark не тратит время на угадывание
# структуры JSON и не падает на полях, которые GitHub добавляет или убирает со временем.
RAW_SCHEMA = """
    id STRING,
    type STRING,
    created_at STRING,
    actor STRUCT<login: STRING>,
    repo STRUCT<id: BIGINT, name: STRING>,
    payload STRUCT<
        action: STRING,
        size: BIGINT,
        issue: STRUCT<title: STRING>,
        pull_request: STRUCT<title: STRING>,
        release: STRUCT<name: STRING>
    >
"""

EVENT_TYPES = [
    "WatchEvent",         # звезда
    "ForkEvent",          # форк
    "PushEvent",          # коммиты
    "PullRequestEvent",   # pull request
    "IssuesEvent",        # issue
    "IssueCommentEvent",  # комментарий к issue или PR
    "ReleaseEvent",       # релиз
]

# Соль для хеша логинов: без неё хеш популярного логина легко подобрать перебором.
SALT = os.environ.get("PULSE_SALT", "github-pulse-css439")


def parse_args():
    p = argparse.ArgumentParser(description="Raw GH Archive JSON -> gh.events, gh.repo_daily")
    p.add_argument("--start", help="first day YYYY-MM-DD (default: all loaded)")
    p.add_argument("--end", help="last day YYYY-MM-DD (default: all loaded)")
    p.add_argument("--hours", default="0,12",
                   help="file hours to use, same for every day (default 0,12 — our sampling)")
    p.add_argument("--stats", action="store_true",
                   help="also count raw rows, duplicates and bots (one extra pass over raw data)")
    p.add_argument("--tag", default="", help="label for the metrics CSV, e.g. cores=2")
    return p.parse_args()


def read_raw(spark, args):
    hours = [int(h) for h in args.hours.split(",")]
    df = (spark.read
          .schema(RAW_SCHEMA)
          .option("basePath", RAW_PATH)
          .option("pathGlobFilter", "*.json.gz")      # не трогаем недокачанные *._loading
          .json(RAW_PATH))
    # date — колонка из имени папки date=YYYY-MM-DD; фильтр по ней = Spark читает только нужные папки
    if args.start:
        df = df.filter(F.col("date") >= F.lit(args.start).cast("date"))
    if args.end:
        df = df.filter(F.col("date") <= F.lit(args.end).cast("date"))
    df = (df.withColumn("src_hour",
                        F.regexp_extract(F.input_file_name(), r"/(\d{2})\.json\.gz$", 1).cast("int"))
            .filter(F.col("src_hour").isin(hours)))
    return df


def clean(raw):
    return (raw
            .filter(F.col("type").isin(EVENT_TYPES) & F.col("id").isNotNull() & F.col("repo.id").isNotNull())
            .withColumn("is_bot", F.coalesce(F.lower(F.col("actor.login")).endswith("[bot]"), F.lit(False)))
            .filter(~F.col("is_bot"))
            .select(
                F.col("id").alias("event_id"),
                F.col("type").alias("event_type"),
                F.to_timestamp("created_at").alias("created_at"),
                F.to_date(F.to_timestamp("created_at")).alias("event_date"),
                "src_hour",
                F.sha2(F.concat(F.lit(SALT), F.col("actor.login")), 256).alias("actor_hash"),
                F.col("repo.id").alias("repo_id"),
                F.col("repo.name").alias("repo_name"),
                F.col("payload.action").alias("action"),
                F.coalesce(F.col("payload.pull_request.title"),
                           F.col("payload.issue.title"),
                           F.col("payload.release.name")).alias("title"),
                F.col("payload.size").alias("push_size"),
            )
            .dropDuplicates(["event_id"]))


def create_tables(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS gh")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS gh.events (
            event_id   STRING,
            event_type STRING,
            created_at TIMESTAMP,
            event_date DATE,
            src_hour   INT,
            actor_hash STRING,
            repo_id    BIGINT,
            repo_name  STRING,
            action     STRING,
            title      STRING,
            push_size  BIGINT
        ) USING iceberg
        PARTITIONED BY (days(created_at))
        TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')
    """)
    spark.sql("""
        CREATE TABLE IF NOT EXISTS gh.repo_daily (
            repo_id       BIGINT,
            repo_name     STRING,
            event_date    DATE,
            stars         BIGINT,
            forks         BIGINT,
            pushes        BIGINT,
            prs_opened    BIGINT,
            issues_opened BIGINT,
            comments      BIGINT,
            releases      BIGINT,
            contributors  BIGINT
        ) USING iceberg
        PARTITIONED BY (months(event_date))
        TBLPROPERTIES ('format-version' = '2')
    """)


def build_repo_daily(events):
    is_ = lambda t: F.col("event_type") == t  # noqa: E731
    contributor_event = F.col("event_type").isin(
        "PushEvent", "PullRequestEvent", "IssuesEvent", "IssueCommentEvent")
    return (events
            .groupBy("repo_id", "event_date")
            .agg(
                F.max("repo_name").alias("repo_name"),
                F.sum(is_("WatchEvent").cast("long")).alias("stars"),
                F.sum(is_("ForkEvent").cast("long")).alias("forks"),
                F.sum(is_("PushEvent").cast("long")).alias("pushes"),
                F.sum((is_("PullRequestEvent") & (F.col("action") == "opened")).cast("long")).alias("prs_opened"),
                F.sum((is_("IssuesEvent") & (F.col("action") == "opened")).cast("long")).alias("issues_opened"),
                F.sum(is_("IssueCommentEvent").cast("long")).alias("comments"),
                F.sum(is_("ReleaseEvent").cast("long")).alias("releases"),
                F.countDistinct(F.when(contributor_event, F.col("actor_hash"))).alias("contributors"),
            )
            .select("repo_id", "repo_name", "event_date", "stars", "forks", "pushes",
                    "prs_opened", "issues_opened", "comments", "releases", "contributors"))


def save_metrics(row):
    os.makedirs(os.path.dirname(METRICS_PATH), exist_ok=True)
    new = not os.path.exists(METRICS_PATH)
    with open(METRICS_PATH, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)


def main():
    args = parse_args()
    spark = SparkSession.builder.appName("github-pulse-process-events").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")   # GitHub пишет время в UTC
    spark.conf.set("spark.sql.shuffle.partitions", "64")  # дедупликация десятков млн строк: мельче куски
    t_start = time.time()

    create_tables(spark)
    raw = read_raw(spark, args)

    stats = {}
    if args.stats:
        t = time.time()
        s = (raw.agg(
                F.count("*").alias("raw_rows"),
                F.sum(F.col("type").isin(EVENT_TYPES).cast("long")).alias("kept_type_rows"),
                F.sum((F.col("type").isin(EVENT_TYPES) &
                       F.lower(F.col("actor.login")).endswith("[bot]")).cast("long")).alias("bot_rows"),
                F.countDistinct("date").alias("days"))
             .first().asDict())
        stats.update(s)
        print(f"[stats] raw {s['raw_rows']:,} events over {s['days']} days, "
              f"{s['kept_type_rows']:,} of the 7 types, {s['bot_rows']:,} from bots "
              f"({time.time() - t:.0f}s)", flush=True)

    # 1. Очистка и запись gh.events (перезаписываются только дни из этого запуска)
    t = time.time()
    events = clean(raw)
    events.writeTo("gh.events").overwritePartitions()
    t_events = time.time() - t

    # 2. Дневные метрики по репозиториям — из только что записанных дней
    t = time.time()
    written = spark.table("gh.events")
    if args.start:
        written = written.filter(F.col("event_date") >= F.lit(args.start).cast("date"))
    if args.end:
        written = written.filter(F.col("event_date") <= F.lit(args.end).cast("date"))
    build_repo_daily(written).createOrReplaceTempView("repo_daily_updates")
    spark.sql("""
        MERGE INTO gh.repo_daily t
        USING repo_daily_updates s
        ON t.repo_id = s.repo_id AND t.event_date = s.event_date
        WHEN MATCHED THEN UPDATE SET repo_name = s.repo_name, stars = s.stars, forks = s.forks, pushes = s.pushes, prs_opened = s.prs_opened, issues_opened = s.issues_opened, comments = s.comments, releases = s.releases, contributors = s.contributors
        WHEN NOT MATCHED THEN INSERT (repo_id, repo_name, event_date, stars, forks, pushes, prs_opened, issues_opened, comments, releases, contributors, topic_cluster) VALUES (s.repo_id, s.repo_name, s.event_date, s.stars, s.forks, s.pushes, s.prs_opened, s.issues_opened, s.comments, s.releases, s.contributors, CAST(NULL AS INT))
    """)
    t_daily = time.time() - t

    # 3. Итоги (ядра считаем после работы: к этому моменту все воркеры точно подключились)
    cores = spark.sparkContext.defaultParallelism
    n_events = written.count()
    n_daily = spark.table("gh.repo_daily").count()
    n_repos = spark.table("gh.repo_daily").select("repo_id").distinct().count()
    total = time.time() - t_start
    if args.stats and stats.get("kept_type_rows"):
        dups = stats["kept_type_rows"] - stats["bot_rows"] - n_events
        print(f"[stats] removed: {stats['bot_rows']:,} bot events, ~{max(dups, 0):,} duplicates", flush=True)

    print("\n" + "=" * 64)
    print(f"gh.events      {n_events:>14,} events in this run's days")
    print(f"gh.repo_daily  {n_daily:>14,} rows total, {n_repos:,} repositories")
    print(f"Time: events {t_events:.0f}s, repo_daily {t_daily:.0f}s, total {total:.0f}s "
          f"on {cores} cores")
    print("Snapshots of gh.events:")
    spark.sql("SELECT committed_at, snapshot_id, operation FROM gh.events.snapshots "
              "ORDER BY committed_at DESC LIMIT 5").show(truncate=False)
    print("=" * 64)

    save_metrics(dict(
        run_at=datetime.now().isoformat(timespec="seconds"), tag=args.tag, cores=cores,
        start=args.start or "all", end=args.end or "all", hours=args.hours,
        events=n_events, repo_daily_rows=n_daily,
        t_events_s=round(t_events, 1), t_repo_daily_s=round(t_daily, 1), t_total_s=round(total, 1)))
    spark.stop()


if __name__ == "__main__":
    main()
