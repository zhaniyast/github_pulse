"""
GitHub Pulse — метка «устойчивый рост» или «хайп» для репозиториев со всплеском звёзд (шаг 17 плана).

Идея: у хайпа звёзды приходят одной волной и пропадают, а участников почти нет.
У устойчивого роста звёзды продолжают идти и после всплеска, а в проекте работают разные люди.

Важно про данные: в GH Archive 2026 года ~96% событий — PushEvent, а доля остальных типов
(звёзды, форки, PR, issues) меняется от недели к неделе в 30–40 раз одновременно у всех типов.
Это артефакт сбора, а не поведение людей. Поэтому «внимание» к репозиторию (звёзды + форки)
считаем в ДОЛЕ от всего внимания за тот же день (на миллион) — так общий подъём или провал архива
сокращается и не выглядит как рост или спад интереса к конкретному проекту.

Алгоритм (всё в Spark по таблице gh.repo_daily):
  1. attention = stars + forks; att_share = attention / (attention всех репозиториев за день) * 1e6.
     День всплеска — день с максимальной att_share.
     Берём только всплески, после которых в данных есть ещё 30 дней наблюдения.
  2. Оставляем топ --top репозиториев по доле внимания в неделю всплеска
     (и не меньше --min-peak звёзд+форков в эту неделю в сырых числах — иначе это шум).
  3. Считаем:
       peak_week_share   — сумма att_share за 7 дней, начиная с дня всплеска;
       after_share       — сумма att_share за дни 7..30 после всплеска;
       retention         — after_share / peak_week_share (сколько интереса осталось);
       active_days_after — сколько дней из 7..30 в проекте были участники (push, PR, issue, комментарий);
       contributor_days  — сумма участников по дням 7..30.
  4. Метка:
       hype      — retention < --hype-retention  И  active_days_after < --hype-active-days
       sustained — retention >= --growth-retention ИЛИ active_days_after >= --growth-active-days
       mixed     — всё остальное.
  Пороги — черновик; подбираются по распределению (см. печать квантилей) и проверке 20 репозиториев вручную.

Результат: таблица gh.repo_labels (перезаписывается целиком при каждом запуске — новый снапшот Iceberg).

Запуск (из папки infra):
    docker compose exec spark-master spark-submit /workspace/jobs/label_repos.py
"""
import argparse

from pyspark.sql import SparkSession, Window, functions as F


def parse_args():
    p = argparse.ArgumentParser(description="gh.repo_daily -> gh.repo_labels (sustained growth vs hype)")
    p.add_argument("--top", type=int, default=500, help="how many spike repos to label (default 500)")
    p.add_argument("--min-peak", type=int, default=15,
                   help="min stars+forks in the spike week, raw counts (default 15)")
    p.add_argument("--follow-days", type=int, default=30, help="days observed after the spike (default 30)")
    p.add_argument("--hype-retention", type=float, default=0.25)
    p.add_argument("--hype-active-days", type=int, default=5)
    p.add_argument("--growth-retention", type=float, default=0.5)
    p.add_argument("--growth-active-days", type=int, default=10)
    return p.parse_args()


def main():
    a = parse_args()
    spark = SparkSession.builder.appName("github-pulse-label-repos").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    daily = spark.table("gh.repo_daily").withColumn("attention", F.col("stars") + F.col("forks"))
    last_day = daily.agg(F.max("event_date")).first()[0]
    latest_spike = F.date_sub(F.lit(last_day), a.follow_days)

    # Доля внимания за день: нормировка на общий объём, который архив собрал в этот день
    totals = daily.groupBy("event_date").agg(F.sum("attention").alias("day_attention"))
    daily = (daily.join(F.broadcast(totals), "event_date")
             .withColumn("att_share", F.col("attention") / F.col("day_attention") * 1e6))

    # 1. День всплеска: максимум доли внимания (при равенстве — более ранний день)
    w = Window.partitionBy("repo_id").orderBy(F.desc("att_share"), F.asc("event_date"))
    spikes = (daily.filter((F.col("attention") > 0) & (F.col("event_date") <= latest_spike))
              .withColumn("rn", F.row_number().over(w))
              .filter("rn = 1")
              .select("repo_id", F.col("event_date").alias("spike_date")))

    # 2–3. Метрики вокруг всплеска
    d = daily.join(spikes, "repo_id").withColumn("day_n", F.datediff("event_date", "spike_date"))
    in_peak = (F.col("day_n") >= 0) & (F.col("day_n") < 7)
    after = (F.col("day_n") >= 7) & (F.col("day_n") <= a.follow_days)
    m = (d.groupBy("repo_id", "spike_date")
         .agg(F.max("repo_name").alias("repo_name"),
              F.sum(F.when(in_peak, F.col("attention")).otherwise(0)).alias("peak_week_attention"),
              F.sum(F.when(in_peak, F.col("stars")).otherwise(0)).alias("peak_week_stars"),
              F.sum(F.when(after, F.col("stars")).otherwise(0)).alias("after_stars"),
              F.sum(F.when(in_peak, F.col("att_share")).otherwise(0)).alias("peak_week_share"),
              F.sum(F.when(after, F.col("att_share")).otherwise(0)).alias("after_share"),
              F.sum(F.when(after & (F.col("contributors") > 0), 1).otherwise(0)).alias("active_days_after"),
              F.sum(F.when(after, F.col("contributors")).otherwise(0)).alias("contributor_days"),
              F.sum(F.when(after, F.col("forks")).otherwise(0)).alias("forks_after"))
         .filter(F.col("peak_week_attention") >= a.min_peak)
         .withColumn("retention", F.round(F.col("after_share") / F.col("peak_week_share"), 3))
         .withColumn("peak_week_share", F.round("peak_week_share", 1))
         .withColumn("after_share", F.round("after_share", 1))
         .orderBy(F.desc("peak_week_share"))
         .limit(a.top))

    # 4. Метка
    labeled = m.withColumn(
        "label",
        F.when((F.col("retention") < a.hype_retention) &
               (F.col("active_days_after") < a.hype_active_days), "hype")
         .when((F.col("retention") >= a.growth_retention) |
               (F.col("active_days_after") >= a.growth_active_days), "sustained")
         .otherwise("mixed"))

    labeled = labeled.select("repo_id", "repo_name", "spike_date", "peak_week_attention", "peak_week_stars",
                             "after_stars", "peak_week_share", "after_share", "retention",
                             "active_days_after", "contributor_days", "forks_after", "label")
    labeled.writeTo("gh.repo_labels").using("iceberg").createOrReplace()

    res = spark.table("gh.repo_labels")
    print("\n" + "=" * 64)
    print(f"Data until {last_day}; spikes up to {last_day} minus {a.follow_days} days; labeled {res.count()} repos")
    res.groupBy("label").count().orderBy("label").show()
    print("Quantiles to tune thresholds (10%, 25%, 50%, 75%, 90%):")
    for col in ("retention", "active_days_after"):
        q = res.approxQuantile(col, [0.1, 0.25, 0.5, 0.75, 0.9], 0.01)
        print(f"   {col:<18} {q}")
    for label in ("sustained", "hype"):
        print(f"\nTop {label}:")
        (res.filter(F.col("label") == label).orderBy(F.desc("peak_week_share"))
            .select("repo_name", "spike_date", "peak_week_attention", "peak_week_share", "retention",
                    "active_days_after")
            .show(10, truncate=40))
    print("=" * 64)
    spark.stop()


if __name__ == "__main__":
    main()
