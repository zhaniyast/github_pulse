"""
GitHub Pulse — эксперимент масштабирования (обязательный по силлабусу «reproducible experiment»).

Один и тот же Spark-джоб (чтение сырого JSON из HDFS -> очистка -> дневные метрики по репозиториям)
запускается на разном числе ядер и на разном объёме данных. В таблицы ничего не пишется —
меряется только вычисление. Результаты: data/metrics/scalability.csv + таблица ускорения в конце.

Запуск (из папки infra; полный набор — 9 прогонов, около часа):
    docker compose exec spark-master python3 /workspace/jobs/benchmark.py
Быстрая проверка:
    docker compose exec spark-master python3 /workspace/jobs/benchmark.py --cores 1,4 --days 3
"""
import argparse
import csv
import os
import subprocess
import sys
import time
from datetime import date, datetime, timedelta
from types import SimpleNamespace

OUT = "/workspace/data/metrics/scalability.csv"
START = date(2026, 7, 1)


def run_one(days: int, hours: str):
    """Сам замер: выполняется внутри отдельного spark-submit с ограничением ядер."""
    sys.path.insert(0, "/workspace/jobs")
    from pyspark.sql import SparkSession, functions as F
    from process_events import build_repo_daily, clean, read_raw

    spark = SparkSession.builder.appName(f"benchmark-{days}d").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "64")
    args = SimpleNamespace(start=START.isoformat(), end=(START + timedelta(days=days - 1)).isoformat(),
                           hours=hours)
    # Весь пайплайн одним действием: чтение JSON -> парсинг -> очистка -> дедупликация -> группировка
    t = time.time()
    n_rows = build_repo_daily(clean(read_raw(spark, args))).count()
    t_job = time.time() - t
    # Число событий в этом диапазоне — из уже готовой gh.events (быстро, по метаданным партиций)
    n_events = (spark.table("gh.events")
                .filter((F.col("event_date") >= F.lit(args.start).cast("date")) &
                        (F.col("event_date") <= F.lit(args.end).cast("date"))).count())
    t_clean, t_agg = t_job, 0.0
    print(f"RESULT events={n_events} rows={n_rows} t_clean={t_clean:.2f} t_agg={t_agg:.2f}", flush=True)
    spark.stop()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--cores", default="1,2,4", help="total cores to try (default 1,2,4)")
    p.add_argument("--days", default="7,30,92", help="data sizes in days from 2026-07-01 (default 7,30,92)")
    p.add_argument("--hours", default="0,12")
    p.add_argument("--run", type=int, help=argparse.SUPPRESS)   # внутренний режим: один замер
    a = p.parse_args()

    if a.run:
        return run_one(a.run, a.hours)

    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    results = []
    for days in [int(d) for d in a.days.split(",")]:
        for cores in [int(c) for c in a.cores.split(",")]:
            print(f"\n>>> {days} days on {cores} core(s) ...", flush=True)
            cmd = ["spark-submit",
                   "--conf", f"spark.cores.max={cores}",
                   "--conf", "spark.executor.cores=1",     # executor = 1 ядро, их число = cores
                   "--conf", "spark.executor.memory=900m",
                   "/workspace/jobs/benchmark.py", "--run", str(days), "--hours", a.hours]
            t = time.time()
            out = subprocess.run(cmd, capture_output=True, text=True)
            wall = time.time() - t
            line = next((l for l in out.stdout.splitlines() if l.startswith("RESULT")), None)
            if out.returncode != 0 or not line:
                print(out.stderr[-2000:])
                print(f"!!! run failed ({days} days, {cores} cores) — see the error above")
                continue
            vals = dict(kv.split("=") for kv in line.split()[1:])
            row = dict(run_at=datetime.now().isoformat(timespec="seconds"), days=days, cores=cores,
                       events=int(vals["events"]), repo_day_rows=int(vals["rows"]),
                       t_job_s=round(float(vals["t_clean"]) + float(vals["t_agg"]), 2),
                       t_wall_s=round(wall, 2))
            results.append(row)
            new = not os.path.exists(OUT)
            with open(OUT, "a", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=list(row))
                if new:
                    w.writeheader()
                w.writerow(row)
            print(f"    {row['events']:,} events: job {row['t_job_s']:.1f}s "
                  f"({row['events'] / row['t_job_s']:,.0f} events/s)", flush=True)

    print("\n" + "=" * 64)
    print(f"{'days':>5} {'cores':>6} {'events':>12} {'job, s':>8} {'speedup':>8} {'efficiency':>11}")
    for days in sorted({r["days"] for r in results}):
        rs = sorted((r for r in results if r["days"] == days), key=lambda r: r["cores"])
        base = rs[0]
        for r in rs:
            speedup = base["t_job_s"] * base["cores"] / r["t_job_s"]   # относительно 1 ядра
            eff = speedup / r["cores"]
            print(f"{days:>5} {r['cores']:>6} {r['events']:>12,} {r['t_job_s']:>8.1f} {speedup:>8.2f} {eff:>10.0%}")
    print(f"\nSaved: {OUT}")
    print("=" * 64)


if __name__ == "__main__":
    main()
